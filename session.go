package mux

import (
	"io"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Session carries many streams over one connection. Its methods are safe to
// call from more than one goroutine at the same time.
//
// A Session sends a ping each 10 seconds. It ends when the program calls Close,
// when the connection fails, or when the peer breaks the protocol, reports an
// error or sends nothing for 20 to 30 seconds. Then it closes the connection,
// and each call that waits returns. To continue, make a new connection and a
// new Session.
type Session struct {
	// conn is the connection. Only the receive goroutine reads from it.
	conn io.ReadWriteCloser
	// isServer is true for a Session from Server. It does not change.
	isServer bool

	// readBuf is the memory that payloadBuf gives out. Only the receive
	// goroutine uses it, so it needs no lock.
	readBuf []byte

	// writeLock lets only one Write to conn run at a time. A goroutine holds
	// it while its element is in the channel. A channel gives the lock in
	// order, so each frame gets its turn; a sync.Mutex does not.
	//
	// Only writeFrame locks it. The receive goroutine must not: see receive.
	writeLock chan struct{}

	// largeFrameLock lets only one frame with more than maxSmallPayload bytes
	// wait for writeLock or go out. Thus a small frame waits for one large
	// frame at most. Only writeFrame locks it, always before writeLock.
	largeFrameLock chan struct{}

	// writeBuf holds the frame that writeFrame writes to conn. writeLock
	// protects it.
	writeBuf []byte

	// sendQueue holds the frames that writeQueued writes: the pings of
	// keepAlive, and the replies and RSTs of the receive goroutine. No
	// goroutine closes it, because the receive goroutine can still send to it
	// when the session ends.
	sendQueue chan header

	// streamsLock protects the four fields below it. A goroutine that holds
	// it must not wait or lock another lock.
	streamsLock sync.Mutex
	// nextStreamID is the ID of the next stream that Open starts.
	nextStreamID uint32
	// streams holds the open streams by ID, from Open and from the peer.
	// Close and an RST from the peer remove a stream.
	streams map[uint32]*Stream
	// unansweredOpens holds the ID of each stream that has an element in
	// openSlots. The value is true after delayRST. It is not a field of Stream,
	// because the answer can arrive after Close has removed the stream.
	unansweredOpens map[uint32]bool
	// acceptQueue holds the streams that the peer opened and that Accept has
	// not taken yet.
	acceptQueue []*Stream

	// openSlots has one element for each stream from Open that can be in the
	// accept queue of the peer: the peer has sent no frame for it, and this
	// end has sent no RST. Open waits while openSlots is full.
	openSlots chan struct{}

	// acceptEvent has one element while acceptQueue can have a stream.
	acceptEvent chan struct{}

	// closedEvent is closed when the session has ended: see isEnded. Close
	// closes it with streamsLock held, and Open looks at it with streamsLock
	// held. Thus Close knows the stream of each Open, or Open sees the end.
	closedEvent chan struct{}
	closeOnce   sync.Once

	// goAwayEvent is closed when the peer has sent a go away with code 0. The
	// peer can send more than one.
	goAwayEvent chan struct{}
	goAwayOnce  sync.Once

	// unansweredPings is the number of pings that keepAlive has sent since
	// the last data from the peer.
	unansweredPings atomic.Int32

	// firstPingAt is the time at which newSession queued the first ping. It
	// does not change.
	firstPingAt time.Time

	// rtt is the round trip in nanoseconds, or 0 before the first reply to a
	// ping. It can be too long, because that reply can wait behind data. Then
	// growAfterLapLocked lowers it. Later replies do not change it.
	rtt atomic.Int64
}

// Client returns a Session for one end of conn. The other end must use Server.
// The Session reads from conn, and closes conn when it ends. It can call Read,
// Write and Close of conn at the same time. After Close, each Read and Write of
// conn must return, also one that waits.
func Client(conn io.ReadWriteCloser) *Session {
	s := newSession(conn, false)
	go s.receive()
	go s.writeQueued()
	go s.keepAlive()
	return s
}

// Server is the same as Client, but the other end of conn must use Client.
func Server(conn io.ReadWriteCloser) *Session {
	s := newSession(conn, true)
	go s.receive()
	go s.writeQueued()
	go s.keepAlive()
	return s
}

// newSession returns a Session that does not read from conn yet.
func newSession(conn io.ReadWriteCloser, isServer bool) *Session {
	var nextStreamID uint32 = 1
	if isServer {
		nextStreamID = 2
	}
	s := &Session{
		conn:            conn,
		isServer:        isServer,
		writeLock:       make(chan struct{}, 1),
		largeFrameLock:  make(chan struct{}, 1),
		sendQueue:       make(chan header, sendBacklog),
		nextStreamID:    nextStreamID,
		streams:         make(map[uint32]*Stream),
		unansweredOpens: make(map[uint32]bool),
		openSlots:       make(chan struct{}, acceptBacklog),
		acceptEvent:     make(chan struct{}, 1),
		closedEvent:     make(chan struct{}),
		goAwayEvent:     make(chan struct{}),
	}
	// Measure the round trip now, while no stream has data to send: see rtt.
	s.firstPingAt = time.Now()
	s.enqueue(header{Type: typePing, Flags: flagSYN})
	return s
}

// Open starts a new stream. It does not wait until the peer accepts the stream.
// If the peer refuses it, the methods of the stream return ErrStreamReset.
//
// When 256 streams from Open wait for the peer to accept or refuse them, Open
// waits too.
func (s *Session) Open() (*Stream, error) {
	select {
	case s.openSlots <- struct{}{}:
	case <-s.closedEvent:
		return nil, ErrSessionClosed
	case <-s.goAwayEvent:
	}

	stream, err := s.addOpenStream()
	if err != nil {
		return nil, err
	}

	err = s.writeFrame(windowUpdate(stream.id, flagSYN, stream.growInitialWindow()), nil)
	if err != nil {
		return nil, err
	}
	return stream, nil
}

// addOpenStream makes the next stream of Open and adds it to the two maps. The
// peer can answer before the write of the SYN returns, so this comes first.
func (s *Session) addOpenStream() (*Stream, error) {
	s.streamsLock.Lock()
	defer s.streamsLock.Unlock()

	// When more than one case is ready, the select in Open takes one at
	// random. These checks choose the error in a fixed order.
	if s.isEnded() {
		return nil, ErrSessionClosed
	}
	select {
	case <-s.goAwayEvent:
		return nil, ErrGoAway
	default:
	}

	// Stop before the ID wraps around: a second SYN for an old ID would end
	// the session. The slot goes back, so that the other Opens that wait
	// return the same error.
	id := s.nextStreamID
	if id > math.MaxUint32-2 {
		<-s.openSlots
		return nil, ErrStreamsExhausted
	}
	s.nextStreamID += 2

	stream := newStream(id, s)
	s.streams[id] = stream
	s.unansweredOpens[id] = false
	return stream, nil
}

// releaseOpenSlot gives the slot of a stream from Open back, if it has one.
// It does not wait: each ID in unansweredOpens has one element in openSlots.
// It returns true if the caller must send the RST that delayRST held back.
func (s *Session) releaseOpenSlot(id uint32) bool {
	s.streamsLock.Lock()
	defer s.streamsLock.Unlock()

	needsRST, ok := s.unansweredOpens[id]
	if ok {
		delete(s.unansweredOpens, id)
		<-s.openSlots
	}
	return needsRST
}

// delayRST holds the RST of Close back until the peer answers the stream: a
// peer can send no answer after an RST. It returns false if the peer has
// answered.
func (s *Session) delayRST(id uint32) bool {
	s.streamsLock.Lock()
	defer s.streamsLock.Unlock()

	_, ok := s.unansweredOpens[id]
	if ok {
		s.unansweredOpens[id] = true
	}
	return ok
}

// Accept waits for the next stream that the peer opened. An error means that
// the session has ended.
//
// At most 256 streams wait for Accept. The session refuses the streams above
// that number.
func (s *Session) Accept() (*Stream, error) {
	for {
		select {
		case <-s.acceptEvent:
		case <-s.closedEvent:
			return nil, ErrSessionClosed
		}

		stream := s.nextAccept()
		if stream == nil {
			continue
		}

		err := s.writeFrame(windowUpdate(stream.id, flagACK, stream.growInitialWindow()), nil)
		if err != nil {
			return nil, err
		}
		return stream, nil
	}
}

// nextAccept takes the first stream from acceptQueue, or returns nil.
func (s *Session) nextAccept() *Stream {
	s.streamsLock.Lock()
	defer s.streamsLock.Unlock()

	if len(s.acceptQueue) == 0 {
		return nil
	}

	stream := s.acceptQueue[0]
	s.acceptQueue[0] = nil
	s.acceptQueue = s.acceptQueue[1:]
	if len(s.acceptQueue) > 0 {
		s.wakeAccept()
	}
	return stream
}

// wakeAccept lets one Accept look at acceptQueue. It does not wait.
func (s *Session) wakeAccept() {
	select {
	case s.acceptEvent <- struct{}{}:
	default:
	}
}

// dropUnaccepted removes stream from acceptQueue, if Accept has not taken it.
func (s *Session) dropUnaccepted(stream *Stream) {
	s.streamsLock.Lock()
	defer s.streamsLock.Unlock()

	if i := slices.Index(s.acceptQueue, stream); i >= 0 {
		s.acceptQueue = slices.Delete(s.acceptQueue, i, i+1)
	}
}

// deleteStream removes the stream with this ID from streams. The caller must
// not hold stateLock or streamsLock.
func (s *Session) deleteStream(id uint32) {
	s.streamsLock.Lock()
	delete(s.streams, id)
	s.streamsLock.Unlock()
}

// Close ends the session and closes the connection. It does not wait until
// the streams are complete: a program that wants its data to arrive must wait
// for that before it calls Close.
//
// Close always returns nil, and a second call does nothing.
func (s *Session) Close() error {
	// writeFrame calls Close with writeLock and largeFrameLock held, so Close
	// must not lock them.
	s.closeOnce.Do(func() {
		// This step comes first: a goroutine that wakes calls isEnded or
		// Open, and must see the end. For streamsLock see closedEvent.
		s.streamsLock.Lock()
		streams := s.streams
		s.streams = nil
		s.acceptQueue = nil
		close(s.closedEvent)
		s.streamsLock.Unlock()

		// Wake each Read, and each Write that waits for window.
		for _, stream := range streams {
			stream.wake()
		}

		// conn.Close comes last, because it can take time.
		s.conn.Close()
	})

	return nil
}

// isEnded returns true when the session has ended. It does not wait and needs
// no lock.
//
// The methods of a Stream call it with stateLock held. Close wakes each
// stream after it has closed closedEvent, so a goroutine that gets false and
// then waits on cond does not miss the Broadcast.
func (s *Session) isEnded() bool {
	select {
	case <-s.closedEvent:
		return true
	default:
		return false
	}
}

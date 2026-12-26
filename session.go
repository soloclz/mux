package mux

import (
	"io"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Session carries many streams over one connection. Each end of the
// connection has a Session: one end from Client, the other from Server. Its
// methods are safe to call from more than one goroutine at the same time.
//
// A Session replies to the pings of the peer, and sends a ping each 10
// seconds. It ends when the program calls Close, when the connection fails,
// when the peer breaks the protocol, reports an error or does not answer two
// pings, and when more than 64 replies and pings wait for the connection.
//
// At the end the Session closes the connection, and each call that waits
// returns. After that Open, Accept, and the Read, Write and CloseWrite of its
// streams return ErrSessionClosed. To continue, make a new connection and a
// new Session.
type Session struct {
	// closeOnce runs the steps in Close one time only.
	closeOnce sync.Once

	// goAwayOnce closes goAwayEvent one time only, because the peer can send
	// more than one go away.
	goAwayOnce sync.Once

	// conn is the connection. Only the receive goroutine reads from it.
	conn io.ReadWriteCloser

	// readBuf is the memory that payloadBuf gives out. Only the receive
	// goroutine uses it, so it needs no lock.
	readBuf []byte

	// isServer is true for a Session from Server. It does not change.
	isServer bool
	// acceptQueue holds the streams that the peer opened and that Accept has
	// not taken yet. Each of them is also in streams.
	acceptQueue chan *Stream

	// sendQueue holds the frames that writeQueued writes: the pings of
	// keepAlive, and the replies and RSTs of the receive goroutine. No
	// goroutine closes it, because the receive goroutine can still send to it
	// when the session ends.
	sendQueue chan header

	// openSlots has one element for each stream from Open that the peer has
	// not answered with ACK or RST. Such a stream uses a place in the accept
	// queue of the peer, so Open waits while openSlots is full.
	openSlots chan struct{}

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

	// streamsLock protects the three fields below it. A goroutine that holds
	// it must not wait or lock another lock.
	streamsLock sync.Mutex
	// nextStreamID is the ID of the next stream that Open starts.
	nextStreamID uint32
	// streams holds the open streams by ID, from Open and from the peer.
	// Close and an RST from the peer remove a stream.
	streams map[uint32]*Stream

	// unansweredOpens holds the ID of each stream that has an element in
	// openSlots. It is not a field of Stream, because the answer can arrive
	// after Close has removed the stream.
	unansweredOpens map[uint32]bool

	// closedEvent is closed when the session has ended: see isEnded. Close
	// closes it with streamsLock held, and Open looks at it with streamsLock
	// held. Thus Close knows the stream of each Open, or Open sees the end.
	closedEvent chan struct{}

	// goAwayEvent is closed when the peer has sent a go away with code 0.
	goAwayEvent chan struct{}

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

// Client returns a Session that uses odd stream IDs. The other end of conn
// must use Server. The Session reads from conn, and closes conn when it ends.
func Client(conn io.ReadWriteCloser) *Session {
	s := newSession(conn, false)
	go s.receive()
	go s.writeQueued()
	go s.keepAlive()
	return s
}

// Server returns a Session that uses even stream IDs. The other end of conn
// must use Client. In all other respects it is the same as Client.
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
		acceptQueue:     make(chan *Stream, acceptBacklog),
		sendQueue:       make(chan header, sendBacklog),
		openSlots:       make(chan struct{}, acceptBacklog),
		writeLock:       make(chan struct{}, 1),
		largeFrameLock:  make(chan struct{}, 1),
		conn:            conn,
		nextStreamID:    nextStreamID,
		isServer:        isServer,
		streams:         make(map[uint32]*Stream),
		unansweredOpens: make(map[uint32]bool),
		closedEvent:     make(chan struct{}),
		goAwayEvent:     make(chan struct{}),
	}
	// Measure the round trip now, while no stream has data to send: see rtt.
	s.firstPingAt = time.Now()
	s.enqueue(header{Type: typePing, Flags: flagSYN})
	return s
}

// deleteStream removes the stream with this ID from streams. The caller must
// not hold stateLock or streamsLock.
func (s *Session) deleteStream(id uint32) {
	s.streamsLock.Lock()
	delete(s.streams, id)
	s.streamsLock.Unlock()
}

// Open starts a new stream and tells the peer about it. It does not wait
// until the peer accepts the stream. If the peer refuses it, the methods of
// the stream return ErrStreamReset.
//
// At most 256 streams from Open can be without an answer. Then Open waits
// until the peer accepts or refuses one of them. Close of a stream is not an
// answer.
//
// Open returns ErrSessionClosed after the end of the session, ErrGoAway after
// a go away of the peer, and ErrStreamsExhausted when there are no more
// stream IDs. It also returns an error if it cannot write to the connection.
func (s *Session) Open() (*Stream, error) {
	select {
	case s.openSlots <- struct{}{}:
	case <-s.closedEvent:
		return nil, ErrSessionClosed
	case <-s.goAwayEvent:
	}

	// When more than one case is ready, select takes one at random. The
	// checks below choose the error in a fixed order.
	s.streamsLock.Lock()
	if s.isEnded() {
		s.streamsLock.Unlock()
		return nil, ErrSessionClosed
	}

	select {
	case <-s.goAwayEvent:
		s.streamsLock.Unlock()
		return nil, ErrGoAway
	default:
	}

	// Stop before the ID wraps around: a second SYN for an old ID would end
	// the session. The slot goes back, so that the other Opens that wait
	// return the same error.
	streamID := s.nextStreamID
	if streamID > math.MaxUint32-2 {
		s.streamsLock.Unlock()
		<-s.openSlots
		return nil, ErrStreamsExhausted
	}

	s.nextStreamID += 2

	h := header{Type: typeWindowUpdate, Flags: flagSYN, StreamID: streamID}
	stream := newStream(streamID, s)

	// The peer can answer before writeFrame returns, so the stream goes into
	// the two maps first.
	s.streams[h.StreamID] = stream
	s.unansweredOpens[h.StreamID] = true
	s.streamsLock.Unlock()

	h.Length = stream.growInitialWindow()
	err := s.writeFrame(h, nil)
	if err != nil {
		return nil, err
	}
	return stream, nil
}

// Accept waits for the next stream that the peer opened and tells the peer
// that it is accepted. The peer can have ended that stream with RST in the
// meantime.
//
// At most 256 streams wait for Accept. The session refuses the streams above
// that number.
//
// After the end of the session Accept returns ErrSessionClosed, also when
// streams are in the queue. It also returns an error if it cannot write to
// the connection.
func (s *Session) Accept() (*Stream, error) {
	select {
	case stream := <-s.acceptQueue:
		// When the two cases are ready, select takes one of them at random.
		if s.isEnded() {
			return nil, ErrSessionClosed
		}

		h := header{Type: typeWindowUpdate, Flags: flagACK, StreamID: stream.id, Length: stream.growInitialWindow()}
		err := s.writeFrame(h, nil)
		if err != nil {
			return nil, err
		}
		return stream, nil
	case <-s.closedEvent:
		return nil, ErrSessionClosed
	}
}

// Close ends the session and closes the connection. It does not wait until
// the streams are complete: a program that wants its data to arrive must wait
// for that before it calls Close.
//
// Each call that waits returns, and later calls return ErrSessionClosed. Read
// still returns the data that arrived before the end. Close always returns
// nil, and a second call does nothing.
func (s *Session) Close() error {
	// writeFrame calls Close with writeLock and largeFrameLock held, so Close
	// must not lock them.
	s.closeOnce.Do(func() {
		// This step comes first: a goroutine that wakes calls isEnded or
		// Open, and must see the end. For streamsLock see closedEvent.
		s.streamsLock.Lock()
		streams := slices.Collect(maps.Values(s.streams))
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

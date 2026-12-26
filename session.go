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
// connection has a Session: one end from Client, the other from Server. Each
// end can open streams. The methods of a Session are safe to call from more
// than one goroutine at the same time.
//
// A Session replies to the pings of the peer, and sends a ping each 10
// seconds. No call of the program is necessary for that. If nothing arrives
// from the peer after two of these pings, the Session ends: the connection can
// be open, but the peer does not answer any more.
//
// A Session ends when the program calls Close, when a read or a write on the
// connection fails, when the peer breaks the protocol or reports an error,
// when the peer does not answer any more, and when more than 64 replies and
// pings wait for the connection. The end is the same in each case: the
// Session closes the connection, each call that waits returns, and after that
// Open, Accept, and the Read, Write and CloseWrite of its streams return
// ErrSessionClosed. The Session does not write to the connection after that,
// and frames that still arrive change no stream. A Session does not start
// again. To continue, the program makes a new connection and a new Session.
type Session struct {
	// closeOnce makes the steps in Close run one time only, for any
	// number of calls to Close and for each cause of the end. Thus the Session
	// calls Close on conn one time only: io.Closer does not say what a second
	// Close does.
	closeOnce sync.Once

	// goAwayOnce closes goAwayEvent one time only. The peer can send more
	// than one go away, and a second close of a channel is a panic. It is not
	// closeOnce, because a sync.Once runs only the first function that it
	// gets.
	goAwayOnce sync.Once

	// conn is the connection. Only the receive goroutine reads from it.
	conn io.ReadWriteCloser

	// readBuf is the memory that payloadBuf gives out. Only the receive
	// goroutine uses it, so it needs no lock. It grows to the largest payload
	// that the peer has sent, at most maxWindowSize.
	readBuf []byte

	// isServer is true for a Session from Server. It does not change, so it
	// needs no lock.
	isServer bool
	// acceptQueue holds the streams that the peer opened and that Accept has
	// not taken yet. Each of them is also in streams, where the receive
	// goroutine finds the stream for a frame.
	acceptQueue chan *Stream

	// sendQueue holds the pings from keepAlive and the frames that the
	// receive goroutine wants to send: the replies to pings, and the RSTs for
	// streams that the session refuses. The receive goroutine must not write
	// to conn, so it puts them here, and writeQueued writes them. No
	// goroutine closes sendQueue, because the receive goroutine can still
	// send to it when the session ends.
	sendQueue chan header

	// openSlots counts the streams from Open that the peer has not answered.
	// The answer is ACK when the peer accepts a stream, or RST when it
	// refuses it. Until then the stream uses a place in the accept queue of
	// the peer, which this end cannot see. Open puts one element in and waits
	// while openSlots is full; the answer takes one element out. Thus Open
	// does not send more streams than the peer has places for, if the peer
	// has the same acceptBacklog. The elements have no value; only their
	// number is important. An Open that returns ErrSessionClosed or ErrGoAway
	// can leave its element in: closedEvent or goAwayEvent is then closed, and
	// no Open waits for a place any more.
	openSlots chan struct{}

	// writeLock lets only one Write to conn run at a time. A goroutine holds
	// it while its element is in the channel. The goroutines that wait for it
	// get it in order, so each frame gets its turn. With a sync.Mutex, a
	// goroutine that comes later can lock it before them.
	//
	// Only writeFrame locks it. The receive goroutine must not lock writeLock:
	// a Write can wait until the peer reads, and then the session would stop
	// reading while the peer waits in the same way.
	writeLock chan struct{}

	// largeFrameLock lets only one large frame at a time wait for writeLock or
	// go out. The other large frames wait here, so a small frame waits for one
	// of them at most. The streams that send much data get the lock in order
	// and take turns. A large frame has a payload of more than
	// maxSmallPayload.
	//
	// Only writeFrame locks it, always before writeLock.
	largeFrameLock chan struct{}

	// writeBuf holds the frame that writeFrame writes to conn. writeLock
	// protects it. It keeps its memory for the next frame, so writeFrame does
	// not allocate for each one.
	writeBuf []byte

	// streamsLock protects the three fields below it. No goroutine holds it
	// while it waits, so the receive goroutine can lock it. A goroutine that
	// holds it must not lock another lock.
	streamsLock sync.Mutex
	// nextStreamID is the ID of the next stream that Open starts.
	nextStreamID uint32
	// streams holds the streams of the session by ID: the streams from Open
	// and the streams that the peer opened. Close and an RST from the peer
	// remove a stream. After that, a frame with its ID is a frame for a
	// stream that is not known.
	streams map[uint32]*Stream

	// unansweredOpens holds the IDs of the streams from Open that the peer
	// has not answered. Each ID in it has one element in openSlots, and the
	// two leave together, so a second answer for the same stream changes
	// nothing. This is not a field of Stream: Close removes a stream from
	// streams before the peer has answered it, and the answer must still find
	// the ID.
	unansweredOpens map[uint32]bool

	// closedEvent is closed when the session has ended. It is the only
	// record of the end. isEnded looks at it and does not wait. Open, Accept,
	// writeQueued and keepAlive wait on it, together with other channels.
	//
	// Close closes it with streamsLock held, and Open looks at it with
	// streamsLock held. Thus Open adds its stream to streams before Close
	// makes its list of the streams, or Open sees the end and adds no
	// stream.
	closedEvent chan struct{}

	// goAwayEvent is closed when the peer has sent a go away with code 0: it
	// accepts no new streams. It stays closed. Open waits on it together with
	// openSlots, because no answer of the peer is of use after that.
	goAwayEvent chan struct{}

	// unansweredPings is the number of pings that keepAlive has sent since
	// the last data from the peer. keepAlive increases it, and activityReader
	// sets it to 0. It is an atomic value and needs no lock: no goroutine
	// waits for it, and no other field must agree with it.
	unansweredPings atomic.Int32

	// firstPingAt is the time at which newSession queued the first ping. It
	// does not change, so it needs no lock.
	firstPingAt time.Time

	// rtt is the time of one round trip in nanoseconds: from firstPingAt to
	// the first reply. It is 0 before that reply. Later replies do not change
	// it, because they can wait behind a lot of data. It is an atomic value,
	// because only the receive goroutine sets it and others can load it.
	rtt atomic.Int64
}

// Client returns a Session that uses odd stream IDs. The other end of conn
// must use Server. The Session reads from conn until the Session ends, and
// it closes conn when it ends. The goroutines that Client starts end with the
// Session.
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

// deleteStream removes the stream with this ID from streams. After that, a
// frame with the ID is a frame for a stream that is not known. The caller must
// not hold stateLock or streamsLock.
func (s *Session) deleteStream(id uint32) {
	s.streamsLock.Lock()
	delete(s.streams, id)
	s.streamsLock.Unlock()
}

// Open starts a new stream and tells the peer about it. It does not wait
// until the peer accepts the stream. If the peer refuses the stream, the
// methods of the stream return ErrStreamReset. Open returns an error if it
// cannot write to the connection.
//
// In three cases Open can start no stream. It then uses no stream ID and
// writes nothing. After the session has ended it returns ErrSessionClosed.
// After a go away of the peer it returns ErrGoAway, but ErrSessionClosed when
// the session has ended too. When there are no more stream IDs it returns
// ErrStreamsExhausted; if 256 streams are without an answer at that time, it
// first waits for one answer, as below. Each of these errors is final for the
// Session: a later Open does not succeed.
//
// At most 256 streams from Open can be without an answer of the peer. Then
// Open waits until the peer accepts or refuses one of them, until the peer
// sends a go away, or until the session ends. Close of a stream is not an
// answer: the peer still holds the stream for its Accept. Thus the peer must
// answer each stream, also one that got a Close before; a Session does. With
// a peer that does not, 256 such streams make Open wait until the session
// ends.
//
// When Open runs in more than one goroutine at the same time, the streams
// can reach the peer in an order that is different from the order of their
// IDs.
func (s *Session) Open() (*Stream, error) {
	select {
	case s.openSlots <- struct{}{}:
	case <-s.closedEvent:
		return nil, ErrSessionClosed
	case <-s.goAwayEvent:
	}

	// The select above only waits. When more than one of its cases is ready it
	// takes one at random, so it cannot choose the error. The checks below do
	// that in a fixed order: the end of the session, then the go away.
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

	// An ID is used one time only, also when the write fails. The peer can
	// still have the stream of an old ID, and a second SYN for it would end
	// the session. Thus Open stops before the addition below wraps around. The
	// last ID is not used. The slot goes back for the other Opens that wait:
	// they must wake and return the same error.
	streamID := s.nextStreamID
	if streamID > math.MaxUint32-2 {
		s.streamsLock.Unlock()
		<-s.openSlots
		return nil, ErrStreamsExhausted
	}

	s.nextStreamID += 2

	h := header{Type: typeWindowUpdate, Flags: flagSYN, StreamID: streamID}
	stream := newStream(streamID, s)

	// The stream goes into the two maps before the SYN goes out: the peer can
	// send data and its answer immediately after it reads the SYN, before
	// writeFrame returns.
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
// that it is accepted. It returns the streams in the order in which they
// arrived. It returns an error if it cannot write to the connection.
//
// Accept also returns a stream that the peer has ended with RST in the
// meantime. It tells the peer about that stream too, because the Open of the
// peer counts the answers.
//
// At most 256 streams wait for Accept. The session refuses the streams that
// the peer opens above that number. The other streams of the session continue.
//
// When the session ends, each Accept that waits returns ErrSessionClosed.
// Each later call returns it too, also when streams are in the queue: those
// streams ended with the session.
func (s *Session) Accept() (*Stream, error) {
	select {
	case stream := <-s.acceptQueue:
		// When the two cases are ready, select takes one of them at random.
		// This check makes the result the same in the two cases.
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

// Close ends the session and closes the connection. It does not wait until the
// streams are complete, and it tells the peer nothing before it closes the
// connection. A program that wants the data of its streams to arrive must wait
// for that before it calls Close.
//
// Each Open, Accept, Read and Write that waits returns. After that Open,
// Accept, and the Read, Write and CloseWrite of the streams return
// ErrSessionClosed. A stream that ended with Close or with an RST before keeps
// its own error. Read still returns the data that arrived before the end: see
// Stream.Read.
//
// Close always returns nil, and a second call does nothing. A write that is in
// progress on the connection fails.
func (s *Session) Close() error {
	// The session also calls Close: receive does when a read fails, the peer
	// breaks the protocol or sendQueue is full, keepAlive does when the peer
	// does not answer, and writeFrame does when a write fails. writeFrame holds
	// writeLock at that time, and can hold largeFrameLock, so Close must not
	// lock them.
	s.closeOnce.Do(func() {
		// The list of the streams and the close of closedEvent are one step
		// with streamsLock held, so each stream of Open is in the list or
		// Open refused it. The list is a copy, because the loop below must
		// not hold streamsLock.
		//
		// This step comes before all the others. A goroutine that the
		// Broadcasts wake calls isEnded, and waits again if the result is
		// false. A goroutine that wakes can also call Open immediately, and
		// Open must see the end.
		s.streamsLock.Lock()
		streams := slices.Collect(maps.Values(s.streams))
		close(s.closedEvent)
		s.streamsLock.Unlock()

		// Wake each Read, and each Write that waits for window.
		for _, stream := range streams {
			stream.wake()
		}

		// conn.Close comes last: it can take time, and the goroutines that
		// wait must not wait for it too.
		s.conn.Close()
	})

	return nil
}

// isEnded returns true when the session has ended. It does not wait, and it
// needs no lock. After true it always returns true. After false the session can
// end at any time: only a goroutine that holds streamsLock stops Close before
// it closes closedEvent, and Open uses that.
//
// The methods of a Stream call it with stateLock held for a different reason.
// Close wakes each stream with its stateLock held, after it has closed
// closedEvent. Thus a goroutine that gets false and then waits on cond does not
// miss the Broadcast.
//
// A goroutine that must wait for the end receives from closedEvent.
func (s *Session) isEnded() bool {
	select {
	case <-s.closedEvent:
		return true
	default:
		return false
	}
}

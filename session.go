package mux

import (
	"bytes"
	"errors"
	"io"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// acceptBacklog is the number of streams that the peer can open before Accept
// takes them. The session refuses a stream above that number. Open uses the
// same number as the limit for the peer: see openSlots.
const acceptBacklog = 256

// repliesBacklog is the number of frames that can wait in sendQueue. When
// the queue is full and one more frame must go out, the session ends: without
// a limit, a peer that sends frames and does not read the replies could use
// all the memory. A peer that reads can also fill the queue, if it sends pings
// or opens too many streams faster than the replies go out.
const repliesBacklog = 64

// maxPayloadSize is the window of a stream in each direction when the stream
// opens: the yamux specification gives 256 KiB. It is also the largest
// payload that a data frame from the peer can have, because no frame can be
// larger than a full window. A frame with a larger payload breaks the
// protocol.
const maxPayloadSize = 256 * 1024

// maxFrameSize is the largest payload that Write puts in one data frame.
// While a frame goes out, no other stream can write to the connection, so a
// small frame lets the other streams send sooner. It is the size of the
// buffer of io.Copy: one Write of a relay is one frame. It is no limit for
// the frames of the peer.
const maxFrameSize = 32 * 1024

// keepAliveInterval is the time between two pings of a session. The session
// ends when two pings, one after the other, get no answer: see sendPing. Thus
// it finds a peer that does not answer any more after 20 to 30 seconds, and a
// short interruption of the network does not end it. The pings also keep a
// connection open that no stream uses: an HTTP proxy can close a connection
// that carries nothing, and one minute is a usual limit.
const keepAliveInterval = 10 * time.Second

var (
	// ErrWriteClosed is the error of a Write on a stream after CloseWrite.
	ErrWriteClosed = errors.New("mux: write on closed stream")
	// ErrStreamClosed is the error of Read, Write and CloseWrite on a stream
	// that this end has ended with Close.
	ErrStreamClosed = errors.New("mux: read/write on closed stream")
	// ErrStreamReset is the error of Read, Write and CloseWrite on a stream
	// that the peer has ended with RST. The peer sends RST for a Close, and
	// to refuse a stream when too many streams wait for its Accept. If a
	// stream gets a Close and an RST, the one that comes first sets the
	// error.
	ErrStreamReset = errors.New("mux: read/write on reset stream")

	// ErrSessionClosed is the error of Open, Accept, Read, Write and
	// CloseWrite after the session has ended. A stream that ended with Close
	// or with an RST before that keeps its own error. Close of a stream
	// returns ErrSessionClosed too when it has an RST to send.
	ErrSessionClosed = errors.New("mux: session closed")
	// ErrStreamsExhausted is the error of Open when the session has used all
	// its stream IDs. The streams that are open continue. To open more
	// streams, the program makes a new Session.
	ErrStreamsExhausted = errors.New("mux: streams exhausted")
	// ErrGoAway is the error of Open after the peer has said that it accepts
	// no new streams. The streams that are open continue, and the peer can
	// still open streams. To open more streams, the program makes a new
	// Session.
	ErrGoAway = errors.New("mux: go away")
)

// payloadReader reads from r and records that the peer is there: each Read that
// gets data sets unansweredPings to 0. The receive goroutine reads the headers
// and the payloads through it. It records each part of a frame and not only a
// full frame, because on a slow connection a payload can take longer than
// keepAliveInterval.
type payloadReader struct {
	r               io.Reader
	unansweredPings *atomic.Int32
}

// Read implements io.Reader. The result is that of r.
func (pr *payloadReader) Read(p []byte) (int, error) {
	n, err := pr.r.Read(p)
	if n > 0 {
		pr.unansweredPings.Store(0)
	}
	return n, err
}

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
	// closeEventOnce makes the steps in Close run one time only, for any
	// number of calls to Close and for each cause of the end. Thus the Session
	// calls Close on conn one time only: io.Closer does not say what a second
	// Close does.
	closeEventOnce sync.Once

	// goAwayEventOnce closes goAwayEvent one time only. The peer can send more
	// than one go away, and a second close of a channel is a panic. It is not
	// closeEventOnce, because a sync.Once runs only the first function that it
	// gets.
	goAwayEventOnce sync.Once

	// conn is the connection. Only the receive goroutine reads from it.
	conn io.ReadWriteCloser
	// isServer is true for a Session from Server. It does not change, so it
	// needs no lock.
	isServer bool
	// acceptQueue holds the streams that the peer opened and that Accept has
	// not taken yet. Each of them is also in streams, where the receive
	// goroutine finds the stream for a frame.
	acceptQueue chan *Stream

	// sendQueue holds the pings from sendPing and the frames that the
	// receive goroutine wants to send: the replies to pings, and the RSTs for
	// streams that the session refuses. The receive goroutine must not write
	// to conn, so it puts them here, and handleReplies writes them. No
	// goroutine closes sendQueue, because the receive goroutine can still
	// send to it when the session ends.
	sendQueue chan [headerSize]byte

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

	// writeLock lets only one Write to conn run at a time. Only writeFrame
	// locks it. The receive goroutine must not lock writeLock: a Write can
	// wait until the peer reads, and then the session would stop reading
	// while the peer waits in the same way.
	writeLock sync.Mutex

	// streamsLock protects the three fields below it. No goroutine holds it
	// while it waits, so the receive goroutine can lock it. A goroutine that
	// holds it must not lock a lock of a stream: Close and receiveRST lock
	// in the opposite order.
	streamsLock sync.Mutex
	// nextStreamID is the ID of the next stream that Open starts.
	nextStreamID uint32
	// streams holds the streams of the session by ID: the streams from Open
	// and the streams that the peer opened. Close and an RST from the peer
	// remove a stream. After that, a frame with its ID is a frame for a
	// stream that is not known.
	streams map[uint32]*Stream

	// unanswered holds the IDs of the streams from Open that the peer has not
	// answered. Each ID in it has one element in openSlots, and the two leave
	// together, so a second answer for the same stream changes nothing. This
	// is not a field of Stream: Close removes a stream from streams before
	// the peer has answered it, and the answer must still find the ID.
	unanswered map[uint32]bool

	// closedEvent is closed when the session has ended. It is the only
	// record of the end. A goroutine needs no lock to look at it: a receive
	// from a closed channel returns immediately, and a select with a default
	// case does not wait on an open one. Accept and handleReplies wait on it.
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

	// unansweredPings is the number of pings that sendPing has sent since the
	// last data from the peer. sendPing increases it, and payloadReader sets
	// it to 0. It is an atomic value and needs no lock: no goroutine waits for
	// it, and no other field must agree with it.
	unansweredPings atomic.Int32
}

// Stream is one stream of a Session. It carries bytes in the two directions,
// in order. Each direction ends separately: CloseWrite ends the direction to
// the peer, and Read returns io.EOF when the peer has ended the other one.
//
// Close ends the stream in the two directions immediately. A stream that the
// program does not use any more must get a Close, also after CloseWrite and
// io.EOF: Close is what removes the stream from its Session.
//
// Each direction has a window of 256 KiB. The peer can send that many bytes
// before Read takes data; after that it waits until Read takes data. Thus a
// stream that no goroutine reads holds 256 KiB at most, and does not stop the
// other streams of the session. Write waits in the same way when the peer
// does not read.
//
// A stream ends with its Session: see Session and ErrSessionClosed.
//
// The methods of a Stream are safe to call at the same time from different
// goroutines.
type Stream struct {
	// id is the stream ID. It does not change.
	id uint32
	// session is the Session that the stream belongs to.
	session *Session
	// stateLock protects the fields below it, as far as cond: all the state
	// of the stream. A goroutine holds it for a short time only. It must not
	// write to the connection while it holds stateLock, because that write
	// can wait for the peer. Thus the receive goroutine, Close, and Close of
	// the session can always lock stateLock. A goroutine that holds it can
	// lock streamsLock of the session, but not sendLock.
	stateLock sync.Mutex
	// buf holds the data that arrived from the peer and that Read has not
	// taken yet. Close and an RST from the peer replace it with an empty one
	// to release its memory: the program or acceptQueue can keep the Stream
	// for a long time after that. Reset of the buffer would keep the memory.
	buf bytes.Buffer
	// receivedFIN is true when the peer has sent FIN. It stays true, and no
	// data goes into buf after that.
	receivedFIN bool

	// closed is true after Close on this end, if the peer did not send RST
	// before that. It stays true.
	closed bool

	// receivedRST is true when the peer has sent RST. It stays true.
	receivedRST bool

	// sentFIN is true after CloseWrite. It stays true.
	sentFIN bool

	// sendWindow is the number of bytes that Write can send before it must
	// wait. Write decreases it, and a window update from the peer increases
	// it.
	sendWindow uint32

	// receiveWindow is the number of bytes that the peer can send. A data
	// frame from the peer decreases it when the header of the frame arrives.
	// Read increases it when it gives window back to the peer.
	receiveWindow uint32

	// taken is the number of bytes that Read took from buf and that Read has
	// not given back to the peer as window. receiveWindow cannot show this
	// number: it changes when data arrives, not when Read takes data.
	taken uint32

	// cond wakes all the goroutines that wait in Read, and a Write that waits
	// for window. Its lock is stateLock. Each change that such a goroutine
	// waits for comes with a Broadcast, also the end of the session. The
	// goroutines wait for different things, so each one must look at the
	// state again when it wakes.
	cond *sync.Cond

	// sendLock lets only one Write or CloseWrite of the stream run at a
	// time. It protects no field. A Write holds it until all its frames are
	// on the connection, so the frames of two Writes do not mix, and no data
	// frame follows the FIN. A goroutine that holds it can wait for the peer
	// and for window, and can lock stateLock. The receive goroutine and Close
	// must not lock sendLock: they cannot wait for a Write.
	sendLock sync.Mutex
}

// Client returns a Session that uses odd stream IDs. The other end of conn
// must use Server. The Session reads from conn until the Session ends, and
// it closes conn when it ends. The goroutines that Client starts end with the
// Session.
func Client(conn io.ReadWriteCloser) *Session {
	s := newSession(conn, false)
	go s.receive()
	go s.handleReplies()
	go s.sendPing()
	return s
}

// Server returns a Session that uses even stream IDs. The other end of conn
// must use Client. In all other respects it is the same as Client.
func Server(conn io.ReadWriteCloser) *Session {
	s := newSession(conn, true)
	go s.receive()
	go s.handleReplies()
	go s.sendPing()
	return s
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
	select {
	case <-s.closedEvent:
		s.streamsLock.Unlock()
		return nil, ErrSessionClosed
	default:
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
	b := h.encode()
	stream := newStream(streamID, s)

	// The stream goes into the two maps before the SYN goes out: the peer can
	// send data and its answer immediately after it reads the SYN, before
	// writeFrame returns.
	s.streams[h.StreamID] = stream
	s.unanswered[h.StreamID] = true
	s.streamsLock.Unlock()
	err := s.writeFrame(b[:])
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
		select {
		case <-s.closedEvent:
			return nil, ErrSessionClosed
		default:
		}

		h := header{Type: typeWindowUpdate, Flags: flagACK, StreamID: stream.id}
		b := h.encode()
		err := s.writeFrame(b[:])
		if err != nil {
			return nil, err
		}
		return stream, nil
	case <-s.closedEvent:
		return nil, ErrSessionClosed
	}
}

// receive reads frames from conn. It queues the streams that the peer opens,
// gives the payload of each data frame to its stream, and tells a stream when
// the peer has sent a window update, its FIN or its RST. It never writes to
// conn, never locks writeLock or the sendLock of a stream, and never waits for
// space in acceptQueue or sendQueue, so it always goes back to reading.
// Only this goroutine reads: while it waits, no stream gets data. What it
// wants to send goes to sendQueue.
//
// It returns when a read fails, when the peer breaks the protocol or reports
// an error, or when sendQueue is full, and then it ends the session with
// Close. When Close runs first, the read fails because conn is closed, and
// receive returns in the same way.
func (s *Session) receive() {
	defer s.Close()
	pr := payloadReader{r: s.conn, unansweredPings: &s.unansweredPings}

	for {
		var hBytes [headerSize]byte
		_, err := io.ReadFull(&pr, hBytes[:])
		if err != nil {
			return
		}
		h, err := decodeHeader(hBytes)
		if err != nil {
			return
		}

		// The peer accepts no new streams. Length is the reason. With code 0
		// the open streams continue. Each other code, also one that the
		// specification does not have, reports an error, and the session ends.
		// The flags and the stream ID have no meaning.
		if h.Type == typeGoAway {
			if h.Length != 0 {
				return
			}
			s.goAwayEventOnce.Do(func() {
				close(s.goAwayEvent)
			})
		}

		// On a ping, SYN asks for a reply; it opens no stream. A ping without
		// SYN is a reply to a ping of this end. payloadReader has recorded that
		// something arrived, and there is nothing more to do. The stream ID of
		// a ping has no meaning.
		if h.Type == typePing && h.Flags&flagSYN != 0 {
			if !s.replyPing(h.Length) {
				return
			}
		}

		// Ping and GoAway frames are for the session, not for a stream. They
		// have no payload, so the next header follows.
		if h.Type != typeData && h.Type != typeWindowUpdate {
			continue
		}

		// From here the frame is for a stream. ID 0 means the session, so
		// the frame breaks the protocol.
		if h.StreamID == 0 {
			return
		}

		// ACK and RST are the answer of the peer to a stream from Open. The
		// first one gives the slot of the stream back. The stream does not
		// have to be in streams: Close can have removed it. The receive from
		// openSlots does not wait, because the ID was in unanswered.
		if h.Flags&(flagACK|flagRST) != 0 {
			s.streamsLock.Lock()
			if s.unanswered[h.StreamID] {
				delete(s.unanswered, h.StreamID)
				<-s.openSlots
			}
			s.streamsLock.Unlock()
		}

		// The peer sets Length. On a data frame it is the size of the
		// payload. Do the check before the stream opens and before the
		// allocation. On a window update Length is not a size, so it has no
		// limit here.
		if h.Type == typeData && h.Length > maxPayloadSize {
			return
		}

		// SYN opens a stream.
		if h.Flags&flagSYN != 0 {
			// The client opens odd IDs and the server even IDs, so a stream
			// from the peer has an ID of the other kind than our own.
			if (h.StreamID&1 == 0) == s.isServer {
				return
			}

			s.streamsLock.Lock()

			// The peer must not open the same stream twice.
			if s.streams[h.StreamID] != nil {
				s.streamsLock.Unlock()
				return
			}

			// Accept can take the stream as soon as it is in the queue, and
			// the program can Close it immediately. Close removes the stream
			// from streams, so the stream must be there before Close can run.
			// Thus the two steps are together with streamsLock held. The
			// select does not wait, because it has a default case.
			//
			// If the queue is full, the session refuses the stream with an
			// RST and does not keep it. The rest of the frame is then for a
			// stream that is not known: a data frame still has a payload
			// that the code below must read.
			stream := newStream(h.StreamID, s)
			select {
			case s.acceptQueue <- stream:
				s.streams[h.StreamID] = stream
			default:
				// Unlock before the return: the deferred Close locks
				// streamsLock.
				if !s.replyRST(h.StreamID) {
					s.streamsLock.Unlock()
					return
				}
			}
			s.streamsLock.Unlock()
		}

		// Find the stream of the frame one time, after the block that opens
		// a stream and before the read of the payload. The read can wait, and
		// a stream that Open adds during that time must not get this payload
		// or this FIN. stream is nil if the stream is not known: the peer
		// never opened it, the session refused it, or Close or an RST removed
		// it.
		s.streamsLock.Lock()
		stream := s.streams[h.StreamID]
		s.streamsLock.Unlock()

		// RST can be on a window update or on a data frame. It ends the
		// stream when the header arrives, so this is before the read of the
		// payload: Read must not wait for a payload that it will not return,
		// and must not return it. An RST for a stream that is not known is
		// ignored and gets no reply: a reply with RST could make the two ends
		// answer each other without end.
		if h.Flags&flagRST != 0 && stream != nil {
			stream.receiveRST()
		}

		// On a window update, Length is the number of bytes that the peer
		// lets this end send in addition. The frame can also have SYN or ACK.
		// The Length of a data frame is not window.
		if h.Type == typeWindowUpdate && stream != nil {
			stream.addSendWindow(h.Length)
		}

		if h.Type == typeData {
			// The peer must not send more than the window of the stream.
			// The check is here, when the header arrives: the session must
			// not allocate memory or wait for a payload that the peer had
			// no right to send. A stream that is not known has no window;
			// the limit for its frames is maxPayloadSize, above.
			if stream != nil && !stream.useReceiveWindow(h.Length) {
				return
			}

			// Read the payload also when the stream is not known: the next
			// header starts after the payload.
			buf := make([]byte, h.Length)
			_, err := io.ReadFull(&pr, buf)
			if err != nil {
				return
			}

			// Data for a stream that is not known is dropped. Data on a
			// frame with RST goes to the stream, and Read does not return
			// it.
			if stream != nil {
				stream.deliver(buf)
			}
		}

		// FIN can also be on the two types of frame. The payload of the
		// frame comes before the end of the data, so this is after the block
		// for data frames. A FIN for a stream that is not known is ignored.
		if h.Flags&flagFIN != 0 && stream != nil {
			stream.receiveFIN()
		}
	}
}

// handleReplies writes the frames in sendQueue to conn, in order, until the
// session ends. It is a goroutine of its own because a write can wait until
// the peer reads. The select has no default case: the goroutine must wait when
// it has nothing to do.
//
// The two cases can be ready at the same time, and then select takes one at
// random. A reply after the end of the session does no harm, because
// writeFrame does not write it. handleReplies does not look at the error of
// writeFrame: a write that fails ends the session, and that closes
// closedEvent.
func (s *Session) handleReplies() {
	for {
		select {
		case <-s.closedEvent:
			return
		case b := <-s.sendQueue:
			s.writeFrame(b[:])
		}
	}
}

// sendPing sends a ping at each keepAliveInterval, until the session ends. It
// ends the session when nothing has arrived since the last two pings. It is a
// goroutine of its own, and it never writes to conn: when the network stops, a
// write can wait without a limit, and then no goroutine would look at the time.
// The ping goes to sendQueue, and handleReplies writes it.
//
// All data from the peer counts as an answer, not only the reply to a ping: on
// a slow connection the reply can wait behind a lot of data. In the worst case
// only the pings of the peer arrive in time. The peer sends one in each
// interval, but its clock is not the same, so one interval can be without a
// ping. That is why one interval without data does not end the session.
func (s *Session) sendPing() {
	t := time.NewTicker(keepAliveInterval)
	defer t.Stop()

	for {
		select {
		case <-s.closedEvent:
			return
		case <-t.C:
			if s.unansweredPings.Load() > 1 {
				s.Close()
				return
			}
			// Count the ping before it goes out. After it, the answer could
			// arrive first, and then the ping would count as not answered.
			s.unansweredPings.Add(1)

			h := header{Type: typePing, Flags: flagSYN, StreamID: 0, Length: 0}
			if !s.enqueue(h) {
				s.Close()
				return
			}
		}
	}
}

// writeFrame writes p, which is one full frame, to conn. All writes to conn
// go through writeFrame, so the bytes of two frames do not mix. The caller
// must not hold streamsLock or the stateLock of a stream: writeFrame can wait
// until the peer reads.
//
// If the write fails, writeFrame ends the session and returns the error of
// the write. A part of the frame can be on the connection, and then the peer
// cannot find the start of the next frame. The other streams must also learn
// that the connection is of no use. Close does not lock writeLock, so
// writeFrame can call it with writeLock held.
//
// After the session has ended, writeFrame writes nothing and returns
// ErrSessionClosed. The session has called Close on conn, and io.WriteCloser
// does not say what Write does after Close. writeFrame looks at closedEvent
// two times. The first check is before writeLock: another frame can hold
// writeLock while it waits for the peer, and a frame that cannot go out must
// not wait for it. The second check is after writeLock: the session can end
// while writeFrame waits for the lock. The checks do not stop a write that
// is in progress when the session ends. That write fails when conn closes.
func (s *Session) writeFrame(p []byte) error {
	select {
	case <-s.closedEvent:
		return ErrSessionClosed
	default:
	}
	s.writeLock.Lock()
	defer s.writeLock.Unlock()
	select {
	case <-s.closedEvent:
		return ErrSessionClosed
	default:
	}
	_, err := s.conn.Write(p)
	if err != nil {
		s.Close()
	}
	return err
}

// newSession returns a Session that does not read from conn yet.
func newSession(conn io.ReadWriteCloser, isServer bool) *Session {
	var nextStreamID uint32 = 1
	if isServer {
		nextStreamID = 2
	}
	return &Session{
		acceptQueue:  make(chan *Stream, acceptBacklog),
		sendQueue:    make(chan [headerSize]byte, repliesBacklog),
		openSlots:    make(chan struct{}, acceptBacklog),
		conn:         conn,
		nextStreamID: nextStreamID,
		isServer:     isServer,
		streams:      make(map[uint32]*Stream),
		unanswered:   make(map[uint32]bool),
		closedEvent:  make(chan struct{}),
		goAwayEvent:  make(chan struct{}),
	}
}

// Close ends the session. It closes the connection and sends no frame before
// that, also not the replies that wait. Each Accept, Read and Write that
// waits returns, and after that Open, Accept, and the Read, Write and
// CloseWrite of its streams return ErrSessionClosed. A stream that ended with
// Close or with an RST before keeps its own error. Read still returns the
// data that arrived before the end: see Stream.Read.
//
// Close always returns nil, and a second call does nothing. Close does not
// wait for a write that is in progress on the connection: it does not lock
// writeLock, and that write fails when the connection closes.
//
// The session also calls Close: the receive goroutine does when a read fails,
// the peer breaks the protocol or sendQueue is full, sendPing does when
// the peer does not answer, and writeFrame does when a write fails.
func (s *Session) Close() error {
	s.closeEventOnce.Do(func() {
		// The list of the streams and the close of closedEvent are one step
		// with streamsLock held, so each stream of Open is in the list or
		// Open refused it. The list is a copy, because the loop below must
		// not hold streamsLock.
		//
		// This step comes before all the others. A goroutine that the
		// Broadcasts wake looks at closedEvent, and waits again if it is not
		// closed. A goroutine that wakes can also call Open immediately, and
		// Open must see the end.
		s.streamsLock.Lock()
		streams := slices.Collect(maps.Values(s.streams))
		close(s.closedEvent)
		s.streamsLock.Unlock()

		// The Broadcast needs stateLock. Without it, a Read that has looked
		// at closedEvent and has not started to wait yet does not get the
		// Broadcast, and waits with no end.
		for _, stream := range streams {
			stream.stateLock.Lock()
			stream.cond.Broadcast()
			stream.stateLock.Unlock()
		}

		// conn.Close comes last: it can take time, and the goroutines that
		// wait must not wait for it too.
		s.conn.Close()
	})

	return nil
}

// replyPing queues the reply to a ping. length is the Length of the ping. It
// is not a size but a value that the peer chose, and the reply has the same
// one: it tells the peer which ping the reply is for. The result is that of
// enqueue.
func (s *Session) replyPing(length uint32) bool {
	h := header{Type: typePing, Flags: flagACK, StreamID: 0, Length: length}
	return s.enqueue(h)
}

// replyRST queues an RST for a stream that the session refuses. The result is
// that of enqueue.
func (s *Session) replyRST(id uint32) bool {
	h := header{Type: typeWindowUpdate, Flags: flagRST, StreamID: id}
	return s.enqueue(h)
}

// enqueue puts h in sendQueue and does not wait. handleReplies writes it. It
// returns false if the queue is full, and then the caller must end the
// session. To drop the frame and continue is not possible: the peer would wait
// for the reply to its ping, or use a stream that this end does not have.
func (s *Session) enqueue(h header) bool {
	b := h.encode()
	select {
	case s.sendQueue <- b:
		return true
	default:
		return false
	}
}

// newStream returns a Stream of s that has no data and a full window in each
// direction. The caller adds it to streams. cond needs the address of
// stateLock, so the Stream exists before cond gets its value.
func newStream(id uint32, s *Session) *Stream {
	stream := Stream{id: id, session: s, sendWindow: maxPayloadSize, receiveWindow: maxPayloadSize}
	stream.cond = sync.NewCond(&stream.stateLock)
	return &stream
}

// Write sends p to the peer. It returns when all of p is written to the
// connection; it does not wait until the peer reads the data. It divides p
// into data frames of at most 32 KiB. If p is empty, Write sends nothing.
//
// Write sends only as many bytes as the window lets it send. When the window
// is empty, Write waits until the peer takes data and sends a window update.
// More than one Write can run on a stream at the same time: the bytes of one
// Write stay together.
//
// Write sends nothing and returns an error when the stream cannot send:
// ErrStreamClosed after Close, ErrStreamReset after an RST from the peer,
// ErrWriteClosed after CloseWrite, and ErrSessionClosed after the end of the
// session. When more than one of these applies, Close and the RST come
// first, then the end of the session, then CloseWrite: a stream that had a
// CloseWrite has not ended, so it ends with the session.
//
// If Close, an RST or the end of the session ends the stream while Write
// runs, Write sends no more frames, and returns the number of bytes that it
// sent and the error. A Write that waits for window returns immediately. If
// the stream ends after Write has sent all of p, Write returns len(p) and
// nil. If Write cannot write to the connection, it returns the number of
// bytes that it sent before and the error.
func (st *Stream) Write(p []byte) (int, error) {
	st.sendLock.Lock()
	defer st.sendLock.Unlock()

	st.stateLock.Lock()
	closed := st.closed
	receivedRST := st.receivedRST
	sentFIN := st.sentFIN
	st.stateLock.Unlock()
	if closed {
		return 0, ErrStreamClosed
	}
	if receivedRST {
		return 0, ErrStreamReset
	}
	select {
	case <-st.session.closedEvent:
		return 0, ErrSessionClosed
	default:
	}
	if sentFIN {
		return 0, ErrWriteClosed
	}

	length := len(p)
	if length == 0 {
		return 0, nil
	}

	offset := 0
	for offset < length {
		left := length - offset

		// Wait for window. Look at closed, receivedRST and closedEvent each
		// time, also when there is window: Close, an RST and the end of the
		// session wake this goroutine, and they must stop a Write that has
		// more frames to send. There is no such check after the last frame:
		// a Write that has sent all of p did not fail.
		st.stateLock.Lock()
		for {
			if st.closed {
				st.stateLock.Unlock()
				return offset, ErrStreamClosed
			}
			if st.receivedRST {
				st.stateLock.Unlock()
				return offset, ErrStreamReset
			}
			select {
			case <-st.session.closedEvent:
				st.stateLock.Unlock()
				return offset, ErrSessionClosed
			default:
			}
			if st.sendWindow > 0 {
				break
			}
			st.cond.Wait()
		}
		// The frame is as large as the three limits let it be. Take its
		// bytes from the window here, and write the frame without stateLock.
		//
		// The peer controls sendWindow, and the value can be larger than
		// an int holds where int has 32 bits. Thus the comparison with
		// sendWindow is in uint32, and only numbers that are not larger
		// than maxFrameSize change type.
		minimum := uint32(min(left, maxFrameSize))
		need := int(min(minimum, st.sendWindow))
		st.sendWindow -= uint32(need)
		st.stateLock.Unlock()

		h := header{Type: typeData, StreamID: st.id, Length: uint32(need)}
		hBytes := h.encode()
		err := st.session.writeFrame(slices.Concat(hBytes[:], p[offset:offset+need]))
		if err != nil {
			return offset, err
		}
		offset += need
	}

	return length, nil
}

// deliver adds p, which arrived from the peer, to buf and wakes the
// goroutines that wait in Read. useReceiveWindow has taken the bytes of p
// from the receive window before.
//
// The peer must not send data after its FIN. deliver drops such data: Read
// can have returned io.EOF, and after that it must not return data. It also
// drops data that arrives after Close or after an RST: no Read takes it, and
// it would use memory. That occurs when the stream ends while the receive
// goroutine reads the payload.
//
// After the end of the session deliver, receiveFIN and receiveRST change
// nothing. Read can have returned ErrSessionClosed, and after that it must
// not return data, io.EOF or a different error. The receive goroutine can
// still read frames at that time, because Close of the connection can take
// time. Each of the three looks at closedEvent with stateLock held, as read
// does. closedEvent only goes from open to closed, so when read has seen the
// end, each later call of the three sees it too.
func (st *Stream) deliver(p []byte) {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()
	select {
	case <-st.session.closedEvent:
		return
	default:
	}
	if !st.receivedFIN && !st.closed && !st.receivedRST {
		st.buf.Write(p)
	}

	st.cond.Broadcast()
}

// receiveFIN records that the peer sends no more data, and wakes the
// goroutines that wait in Read. A second call changes nothing. After the end
// of the session it changes nothing: see deliver.
func (st *Stream) receiveFIN() {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()
	select {
	case <-st.session.closedEvent:
		return
	default:
	}
	st.receivedFIN = true

	st.cond.Broadcast()
}

// receiveRST records that the peer has ended the stream in the two
// directions, drops the data that no Read took, removes the stream from the
// session, and wakes the goroutines that wait in Read and a Write that waits
// for window. It does not lock sendLock: a Write holds sendLock while it
// waits, and the receive goroutine must not wait for it. A Write that waits
// for the connection sees receivedRST before its next frame. After the end of
// the session it changes nothing: see deliver.
func (st *Stream) receiveRST() {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()
	select {
	case <-st.session.closedEvent:
		return
	default:
	}

	st.receivedRST = true
	st.buf = bytes.Buffer{}

	st.session.streamsLock.Lock()
	delete(st.session.streams, st.id)
	st.session.streamsLock.Unlock()

	st.cond.Broadcast()
}

// addSendWindow adds n, the Length of a window update from the peer, to
// sendWindow, and wakes a Write that waits for window. It does not look for
// an overflow: a peer that makes the number wrap around only stops the data
// to its own end.
func (st *Stream) addSendWindow(n uint32) {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()
	st.sendWindow += n

	st.cond.Broadcast()
}

// useReceiveWindow takes n bytes, the size of the payload of a data frame
// from the peer, from receiveWindow. It returns false and takes nothing if
// the peer has fewer than n bytes of window: the peer broke the protocol.
// The receive goroutine calls it when the header of the frame arrives, and
// reads the payload after that.
func (st *Stream) useReceiveWindow(n uint32) bool {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()

	if n > st.receiveWindow {
		return false
	}
	st.receiveWindow -= n
	return true
}

// Read copies data from the peer into p and returns the number of bytes. It
// waits until at least one byte is available. It can return fewer bytes than
// len(p), and the bytes of one Write of the peer can arrive in more than one
// Read.
//
// When the peer has ended its direction and Read has returned all the data
// that arrived before that, Read returns 0 and io.EOF, also on each later
// call. CloseWrite on this end does not change what Read does.
//
// After Close on this end Read returns ErrStreamClosed, and after an RST
// from the peer it returns ErrStreamReset. In the two cases Read does not
// return the data that arrived before and that no Read took. A Read that
// waits returns the error immediately.
//
// Read also gives window back to the peer, so that the peer can send more.
// When the bytes that Read took since the last window update are half of
// the window or more, Read sends one window update for all of them. Read
// writes it to the connection after read has released stateLock. If that
// write fails, Read returns the bytes that it took and a nil error: the read
// did not fail, and more data can be in buf. writeFrame has ended the
// session, so a later Read reports that.
//
// After the FIN of the peer Read sends no window update. The peer sends no
// more data, so it needs no window, and it can have closed the connection.
//
// When the session ends, Read still returns the data that arrived before.
// After that data it returns io.EOF if the FIN of the peer arrived, because
// the peer sent all its data, and ErrSessionClosed if not, because data can
// be missing. A Read that waits returns immediately.
//
// If p is empty, Read returns 0 and nil immediately. More than one goroutine
// can wait in Read.
func (st *Stream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}

	n, delta, err := st.read(p)
	if delta > 0 {
		h := header{Type: typeWindowUpdate, StreamID: st.id, Length: delta}
		b := h.encode()
		st.session.writeFrame(b[:])
	}
	return n, err
}

// read is the part of Read that needs stateLock. It returns the number of
// bytes that it copied into p. It also returns the number of bytes of window
// that Read must give to the peer, which is 0 when no window update is due.
// read adds that number to receiveWindow before it returns, because the peer
// can send the bytes as soon as it gets the window update. After the FIN of
// the peer that number is always 0. read makes that decision because
// receivedFIN needs stateLock, and Read does not hold it.
//
// cond.Wait unlocks stateLock while it waits and locks it again before it
// returns, so the checks in the loop always run with stateLock held.
func (st *Stream) read(p []byte) (int, uint32, error) {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()

	for {
		if st.closed {
			return 0, 0, ErrStreamClosed
		}
		if st.receivedRST {
			return 0, 0, ErrStreamReset
		}
		if st.buf.Len() > 0 {
			written, err := st.buf.Read(p)
			if err != nil {
				return 0, 0, err
			}
			st.taken += uint32(written)
			delta := uint32(0)
			if st.taken >= maxPayloadSize/2 && !st.receivedFIN {
				delta = st.taken
				st.receiveWindow += delta
				st.taken = 0
			}
			return written, delta, nil
		}
		if st.receivedFIN {
			return 0, 0, io.EOF
		}
		// The end of the session comes after the data and the FIN. A peer
		// that has sent all its data and its FIN can close the connection
		// immediately, and that stream ended in the usual way.
		select {
		case <-st.session.closedEvent:
			return 0, 0, ErrSessionClosed
		default:
		}
		st.cond.Wait()
	}
}

// CloseWrite tells the peer that this end sends no more data: the peer reads
// the data that Write sent before, and then io.EOF. The other direction stays
// open, so Read continues to work. It returns an error if it cannot write to
// the connection.
//
// A second call does nothing and returns nil. If Write runs in another
// goroutine at the same time, Write either sends its data before the end or
// returns ErrWriteClosed. CloseWrite waits for a Write that is in progress,
// also while that Write waits for window: the FIN is the last frame of the
// direction.
//
// After Close on this end CloseWrite sends nothing and returns
// ErrStreamClosed. After an RST from the peer it sends nothing and returns
// ErrStreamReset. After the end of the session it sends nothing and returns
// ErrSessionClosed, also on a stream that had a CloseWrite before: if that
// CloseWrite could not write the FIN, nil would tell the caller that the
// peer got it.
func (st *Stream) CloseWrite() error {
	st.sendLock.Lock()
	defer st.sendLock.Unlock()
	st.stateLock.Lock()

	closed := st.closed
	receivedRST := st.receivedRST

	if closed {
		st.stateLock.Unlock()
		return ErrStreamClosed
	}

	if receivedRST {
		st.stateLock.Unlock()
		return ErrStreamReset
	}

	select {
	case <-st.session.closedEvent:
		st.stateLock.Unlock()
		return ErrSessionClosed
	default:
	}

	if st.sentFIN {
		st.stateLock.Unlock()
		return nil
	}

	st.sentFIN = true
	st.stateLock.Unlock()

	h := header{Type: typeWindowUpdate, Flags: flagFIN, StreamID: st.id}
	b := h.encode()
	return st.session.writeFrame(b[:])
}

// Close ends the stream in the two directions. After it, Read, Write and
// CloseWrite return ErrStreamClosed, a Read that waits returns immediately,
// and data that no Read took is dropped. Close removes the stream from the
// session. If the peer sent an RST before Close, the three methods continue
// to return ErrStreamReset.
//
// Close sends an RST, so that the peer stops: Read and Write on the peer
// fail. It sends nothing when the peer has nothing to learn: the two
// directions ended with FIN, the peer sent an RST, or Close ran before. In
// these cases it returns nil. It returns an error if it cannot write to the
// connection. After the end of the session there is no connection for the
// RST: Close sends nothing and returns ErrSessionClosed.
//
// Close does not wait until a Write or a CloseWrite of the same stream has
// finished, and it does not wait for window: it is the call that stops them.
// A goroutine that waits in Read, or in Write for window, wakes before the
// RST goes out. The RST goes out after the frame that is on the connection
// at that time. One frame of a Write or a CloseWrite that is in progress can
// follow the RST; the peer ignores it.
func (st *Stream) Close() error {
	st.stateLock.Lock()
	receivedFIN := st.receivedFIN
	sentFIN := st.sentFIN
	st.buf = bytes.Buffer{}
	if st.closed {
		st.stateLock.Unlock()
		return nil
	}

	if st.receivedRST {
		st.stateLock.Unlock()
		return nil
	}

	st.session.streamsLock.Lock()
	delete(st.session.streams, st.id)
	st.session.streamsLock.Unlock()

	st.closed = true

	st.cond.Broadcast()
	st.stateLock.Unlock()

	if receivedFIN && sentFIN {
		return nil
	}

	h := header{Type: typeWindowUpdate, Flags: flagRST, StreamID: st.id}
	b := h.encode()
	return st.session.writeFrame(b[:])
}

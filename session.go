package mux

import (
	"bytes"
	"io"
	"slices"
	"sync"
)

// acceptBacklog is the number of streams that the peer can open before Accept
// takes them.
const acceptBacklog = 256

// maxPayloadSize is the largest payload that a data frame from the peer can
// have. It is the initial receive window of a stream in the yamux
// specification. A frame with a larger payload breaks the protocol.
const maxPayloadSize = 256 * 1024

// Session carries many streams over one connection. Each end of the
// connection has a Session: one end from Client, the other from Server. Each
// end can open streams. The methods of a Session are safe to call from more
// than one goroutine at the same time.
type Session struct {
	// conn is the connection. Only the receive goroutine reads from it.
	conn io.ReadWriteCloser
	// isServer is true for a Session from Server. It does not change, so it
	// needs no lock.
	isServer bool
	// acceptQueue holds the streams that the peer opened and that Accept has
	// not taken yet.
	acceptQueue chan *Stream

	// writeLock lets only one Write to conn run at a time. Only writeFrame
	// locks it. The receive goroutine must not lock writeLock: a Write can
	// wait until the peer reads, and then the session would stop reading
	// while the peer waits in the same way.
	writeLock sync.Mutex

	// streamsLock protects the two fields below it. No goroutine holds it
	// while it waits, so the receive goroutine can lock it.
	streamsLock sync.Mutex
	// nextStreamID is the ID of the next stream that Open starts.
	nextStreamID uint32
	// streams holds all streams of the session by ID: the streams from Open
	// and the streams that the peer opened.
	streams map[uint32]*Stream
}

// Stream is one stream of a Session. It carries bytes in the two directions,
// in order. Read and Write are safe to call at the same time from different
// goroutines.
type Stream struct {
	// lock protects buf. No goroutine holds it while it waits, so the receive
	// goroutine can lock it.
	lock sync.Mutex
	// id is the stream ID. It does not change.
	id uint32
	// session is the Session that the stream belongs to.
	session *Session
	// buf holds the data that arrived from the peer and that Read has not
	// taken yet.
	buf bytes.Buffer
	// notify tells Read that buf has new data. It holds at most one value:
	// one value is sufficient to make Read look at buf again.
	notify chan struct{}
}

// Client returns a Session that uses odd stream IDs. The other end of conn
// must use Server. The Session reads from conn until a read fails or the peer
// breaks the protocol, and then it closes conn.
func Client(conn io.ReadWriteCloser) *Session {
	s := newSession(conn, false)
	go s.receive()
	return s
}

// Server returns a Session that uses even stream IDs. The other end of conn
// must use Client. In all other respects it is the same as Client.
func Server(conn io.ReadWriteCloser) *Session {
	s := newSession(conn, true)
	go s.receive()
	return s
}

// Open starts a new stream and tells the peer about it. It does not wait
// until the peer accepts the stream. It returns an error if it cannot write
// to the connection.
//
// When Open runs in more than one goroutine at the same time, the streams
// can reach the peer in an order that is different from the order of their
// IDs.
func (s *Session) Open() (*Stream, error) {
	s.streamsLock.Lock()

	// An ID is used one time only, also when the write fails.
	streamID := s.nextStreamID
	s.nextStreamID += 2

	h := header{Type: typeWindowUpdate, Flags: flagSYN, StreamID: streamID}
	b := h.encode()
	stream := newStream(streamID, s)

	// The stream goes into the map before the SYN goes out: the peer can
	// send data immediately after it reads the SYN.
	s.streams[h.StreamID] = stream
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
// If the connection ends while no stream is in the queue, Accept does not
// return.
func (s *Session) Accept() (*Stream, error) {
	stream := <-s.acceptQueue

	h := header{Type: typeWindowUpdate, Flags: flagACK, StreamID: stream.id}
	b := h.encode()
	err := s.writeFrame(b[:])
	if err != nil {
		return nil, err
	}
	return stream, nil
}

// receive reads frames from conn. It queues the streams that the peer opens
// and gives the payload of each data frame to its stream. It never writes to
// conn and never locks writeLock, so it always goes back to reading. It
// returns, and closes conn, when a read fails or when the peer breaks the
// protocol. If acceptQueue is full, it waits until Accept takes a stream.
func (s *Session) receive() {
	defer s.conn.Close()

	for {
		var hBytes [headerSize]byte
		_, err := io.ReadFull(s.conn, hBytes[:])
		if err != nil {
			return
		}
		h, err := decodeHeader(hBytes)
		if err != nil {
			return
		}

		// Ping and GoAway frames are for the session, not for a stream. They
		// have no payload. The session ignores them.
		if h.Type != typeData && h.Type != typeWindowUpdate {
			continue
		}

		// From here the frame is for a stream. ID 0 means the session, so
		// the frame breaks the protocol.
		if h.StreamID == 0 {
			return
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

			stream := newStream(h.StreamID, s)
			s.streams[h.StreamID] = stream
			s.streamsLock.Unlock()
			s.acceptQueue <- stream
		}
		if h.Type == typeData {
			// Find the stream before the read of the payload. The read can
			// wait, and a stream that Open adds during that time must not
			// get this payload.
			s.streamsLock.Lock()
			stream := s.streams[h.StreamID]
			s.streamsLock.Unlock()

			// Read the payload also when the stream is not known: the next
			// header starts after the payload.
			buf := make([]byte, h.Length)
			_, err := io.ReadFull(s.conn, buf)
			if err != nil {
				return
			}

			// Data for a stream that is not known is dropped.
			if stream == nil {
				continue
			}

			stream.writeBuf(buf)
		}
	}
}

// writeFrame writes p, which is one full frame, to conn. All writes to conn
// go through writeFrame, so the bytes of two frames do not mix. The caller
// must not hold streamsLock or the lock of a stream: writeFrame can wait
// until the peer reads.
func (s *Session) writeFrame(p []byte) error {
	s.writeLock.Lock()
	defer s.writeLock.Unlock()
	_, err := s.conn.Write(p)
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
		conn:         conn,
		nextStreamID: nextStreamID,
		isServer:     isServer,
		streams:      make(map[uint32]*Stream),
	}
}

// newStream returns a Stream of s that has no data. The caller adds it to
// streams.
func newStream(id uint32, s *Session) *Stream {
	return &Stream{id: id, session: s, notify: make(chan struct{}, 1)}
}

// Write sends p to the peer in one data frame. It returns when the frame is
// written to the connection; it does not wait until the peer reads the data.
// It returns an error if it cannot write to the connection. If p is empty,
// Write sends nothing.
//
// p must not be larger than 256 KiB: the peer ends the session when a data
// frame is larger.
func (st *Stream) Write(p []byte) (int, error) {
	length := len(p)
	if length == 0 {
		return 0, nil
	}

	h := header{Type: typeData, StreamID: st.id, Length: uint32(length)}
	hBytes := h.encode()
	err := st.session.writeFrame(slices.Concat(hBytes[:], p))
	if err != nil {
		return 0, err
	}

	return length, nil
}

// writeBuf adds p, which arrived from the peer, to buf and tells Read about
// it. It does not wait: if notify already holds a value, Read will look at
// buf again in any case.
func (st *Stream) writeBuf(p []byte) {
	st.lock.Lock()
	defer st.lock.Unlock()
	st.buf.Write(p)

	select {
	case st.notify <- struct{}{}:
	default:
	}
}

// Read copies data from the peer into p and returns the number of bytes. It
// waits until at least one byte is available. It can return fewer bytes than
// len(p), and the bytes of one Write of the peer can arrive in more than one
// Read.
//
// If the connection ends while no data is available, Read does not return.
func (st *Stream) Read(p []byte) (int, error) {
	for {
		st.lock.Lock()
		if st.buf.Len() > 0 {
			written, err := st.buf.Read(p)
			if err != nil {
				st.lock.Unlock()
				return 0, err
			}
			st.lock.Unlock()
			return written, nil
		}
		st.lock.Unlock()
		<-st.notify
	}
}

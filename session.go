package mux

import (
	"io"
	"sync"
)

// acceptBacklog is the number of streams that the peer can open before Accept
// takes them.
const acceptBacklog = 256

// Session carries many streams over one connection. Each end of the
// connection has a Session: one end from Client, the other from Server. Each
// end can open streams. The methods of a Session are safe to call from more
// than one goroutine at the same time.
type Session struct {
	// mu protects nextStreamID. A goroutine also holds mu while it writes a
	// frame to conn, so that only one Write runs at a time. The receive
	// goroutine must not lock mu: a Write can wait until the peer reads, and
	// then the session would stop reading while the peer waits in the same way.
	mu sync.Mutex
	// conn is the connection. Only the receive goroutine reads from it.
	conn io.ReadWriteCloser
	// nextStreamID is the ID of the next stream that Open starts.
	nextStreamID uint32
	// acceptQueue holds the streams that the peer opened and that Accept has
	// not taken yet.
	acceptQueue chan *Stream
	// isServer is true for a Session from Server. It does not change, so it
	// needs no lock.
	isServer bool
	// streams holds the streams that the peer opened, by ID. Only the receive
	// goroutine uses it, so it needs no lock.
	streams map[uint32]*Stream
}

// Stream is one stream of a Session. It cannot carry data yet.
type Stream struct {
	id uint32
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
func (s *Session) Open() (*Stream, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	streamID := s.nextStreamID
	h := header{Type: typeWindowUpdate, Flags: flagSYN, StreamID: streamID}
	b := h.encode()
	_, err := s.conn.Write(b[:])
	if err != nil {
		return nil, err
	}
	s.nextStreamID += 2
	return &Stream{id: streamID}, nil
}

// Accept waits for the next stream that the peer opened and tells the peer
// that it is accepted. It returns the streams in the order in which they
// arrived. It returns an error if it cannot write to the connection.
//
// If the connection ends while no stream is in the queue, Accept does not
// return.
func (s *Session) Accept() (*Stream, error) {
	stream := <-s.acceptQueue

	s.mu.Lock()
	defer s.mu.Unlock()
	h := header{Type: typeWindowUpdate, Flags: flagACK, StreamID: stream.id}
	b := h.encode()
	_, err := s.conn.Write(b[:])
	if err != nil {
		return nil, err
	}

	return stream, nil
}

// receive reads frames from conn and queues the streams that the peer opens.
// It never writes to conn and never locks mu, so it always goes back to
// reading. It returns, and closes conn, when a read fails or when the peer
// breaks the protocol. If acceptQueue is full, it waits until Accept takes a
// stream.
func (s *Session) receive() {
	defer s.conn.Close()

	for {
		var b [headerSize]byte
		_, err := io.ReadFull(s.conn, b[:])
		if err != nil {
			return
		}
		h, err := decodeHeader(b)
		if err != nil {
			return
		}
		// SYN opens a stream only on these two types. On a ping it marks a
		// request.
		if (h.Type == typeData || h.Type == typeWindowUpdate) && h.Flags&flagSYN != 0 {
			// ID 0 means the session, not a stream.
			if h.StreamID == 0 {
				return
			}
			// The client opens odd IDs and the server even IDs, so a stream
			// from the peer has an ID of the other kind than our own.
			if (h.StreamID&1 == 0) == s.isServer {
				return
			}
			// The peer must not open the same stream twice.
			if s.streams[h.StreamID] != nil {
				return
			}

			stream := Stream{id: h.StreamID}
			s.streams[h.StreamID] = &stream
			s.acceptQueue <- &stream
		}
	}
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

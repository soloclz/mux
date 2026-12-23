package mux

import (
	"bytes"
	"errors"
	"io"
	"slices"
	"sync"
)

// acceptBacklog is the number of streams that the peer can open before Accept
// takes them.
const acceptBacklog = 256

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

var (
	// ErrWriteClosed is the error of a Write on a stream after CloseWrite.
	ErrWriteClosed = errors.New("mux: write on closed stream")
	// ErrStreamClosed is the error of Read, Write and CloseWrite on a stream
	// that this end has ended with Close.
	ErrStreamClosed = errors.New("mux: read/write on closed stream")
	// ErrStreamReset is the error of Read, Write and CloseWrite on a stream
	// that the peer has ended with RST, which is what Close on the peer
	// sends. If a stream gets a Close and an RST, the one that comes first
	// sets the error.
	ErrStreamReset = errors.New("mux: read/write on reset stream")
)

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
	// can wait for the peer. Thus the receive goroutine and Close can always
	// lock stateLock. A goroutine that holds it can lock streamsLock of the
	// session, but not sendLock.
	stateLock sync.Mutex
	// buf holds the data that arrived from the peer and that Read has not
	// taken yet.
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
	// waits for comes with a Broadcast. The goroutines wait for different
	// things, so each one must look at the state again when it wakes.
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

// receive reads frames from conn. It queues the streams that the peer opens,
// gives the payload of each data frame to its stream, and tells a stream when
// the peer has sent a window update, its FIN or its RST. It never writes to
// conn and never locks writeLock or the sendLock of a stream, so it always
// goes back to reading. It returns, and closes conn, when a read fails or
// when the peer breaks the protocol. If acceptQueue is full, it waits until
// Accept takes a stream.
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

		// Find the stream of the frame one time, after the block that opens
		// a stream and before the read of the payload. The read can wait, and
		// a stream that Open adds during that time must not get this payload
		// or this FIN. stream is nil if the stream is not known: the peer
		// never opened it, or Close or an RST removed it.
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
			_, err := io.ReadFull(s.conn, buf)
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

// writeFrame writes p, which is one full frame, to conn. All writes to conn
// go through writeFrame, so the bytes of two frames do not mix. The caller
// must not hold streamsLock or the stateLock of a stream: writeFrame can wait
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

// newStream returns a Stream of s that has no data and a full window in each
// direction. The caller adds it to streams. cond needs the address of stateLock, so the Stream exists before
// cond gets its value.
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
// ErrStreamClosed after Close, ErrStreamReset after an RST from the peer, and
// ErrWriteClosed after CloseWrite.
//
// If Close or an RST ends the stream while Write runs, Write sends no more
// frames, and returns the number of bytes that it sent and the error. A Write
// that waits for window returns immediately. If the stream ends after Write
// has sent all of p, Write returns len(p) and nil. If Write cannot write to
// the connection, it returns the number of bytes that it sent before and the
// error.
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

		// Wait for window. Look at closed and receivedRST each time, also
		// when there is window: Close and an RST wake this goroutine, and
		// they must stop a Write that has more frames to send. There is no
		// such check after the last frame: a Write that has sent all of p
		// did not fail.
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
// can have returned io.EOF, and after that it must not return data. Data
// that arrives after Close or after an RST goes into buf, but Read does not
// return it.
func (st *Stream) deliver(p []byte) {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()
	if !st.receivedFIN {
		st.buf.Write(p)
	}

	st.cond.Broadcast()
}

// receiveFIN records that the peer sends no more data, and wakes the
// goroutines that wait in Read. A second call changes nothing.
func (st *Stream) receiveFIN() {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()
	st.receivedFIN = true

	st.cond.Broadcast()
}

// receiveRST records that the peer has ended the stream in the two
// directions, removes the stream from the session, and wakes the goroutines
// that wait in Read and a Write that waits for window. It does not lock
// sendLock: a Write holds sendLock while it waits, and the receive goroutine
// must not wait for it. A Write that waits for the connection sees
// receivedRST before its next frame.
func (st *Stream) receiveRST() {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()
	st.receivedRST = true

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
// write fails, Read returns the bytes that it took and the error.
//
// After the FIN of the peer Read sends no window update. The peer sends no
// more data, and it can have closed the connection: a write that fails there
// would make Read return an error while data is still in buf.
//
// If p is empty, Read returns 0 and nil immediately. More than one goroutine
// can wait in Read. If the connection ends while no data is available, Read
// does not return.
func (st *Stream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}

	n, delta, err := st.read(p)
	if delta > 0 {
		h := header{Type: typeWindowUpdate, StreamID: st.id, Length: delta}
		b := h.encode()
		err = st.session.writeFrame(b[:])
		if err != nil {
			return n, err
		}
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
// ErrStreamReset.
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
// connection.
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

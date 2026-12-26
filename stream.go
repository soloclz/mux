package mux

import (
	"bytes"
	"io"
	"sync"
	"time"
)

// Stream is one stream of a Session. It carries bytes in the two directions,
// in order. Each direction ends separately: CloseWrite ends the direction to
// the peer, and Read returns io.EOF when the peer has ended the other one.
// Each stream must get a Close, also after CloseWrite and io.EOF, because
// Close removes it from its Session.
//
// Each direction has a window. The peer can send 1 MiB before Read takes
// data, so a stream that no goroutine reads does not stop the other streams.
// The window grows, to 4 MiB at most, when it is too small for the network.
// The peer sets the size of the window for Write.
//
// A Stream has no deadlines. Close stops a Read that waits, and a Write that
// waits for window. The methods are safe to call at the same time from
// different goroutines.
type Stream struct {
	// id is the stream ID. It does not change.
	id      uint32
	session *Session
	// stateLock protects the fields below it, as far as cond. A goroutine
	// that holds it must not write to the connection or lock another lock, so
	// that the receive goroutine and Close never wait long for it.
	stateLock sync.Mutex
	// unread holds the data that arrived and that Read has not taken yet.
	// Close and an RST replace it with an empty one, because Reset would keep
	// the memory.
	unread bytes.Buffer

	// sentFIN is true after CloseWrite.
	sentFIN bool

	// writeErr is ErrStreamClosed after Close, or ErrStreamReset after an RST
	// from the peer. The one that comes first stays.
	writeErr error

	// readErr is the error of Read when unread is empty: io.EOF after a FIN,
	// or ErrStreamReset after an RST. The one that comes first stays, but
	// Close always replaces it.
	readErr error

	// sendWindow is the number of bytes that Write can send before it must
	// wait for a window update.
	sendWindow uint32

	// unreturned is the number of bytes that Read took from unread and has not
	// given back to the peer as window.
	unreturned uint32

	// fullWindow is the size of the window that this end gives to the peer.
	// The peer can send the part that unread and unreturned do not use.
	fullWindow uint32

	// lapBytes is the number of bytes that Read has given back in this lap,
	// and lapStartAt is the start of the lap: see growAfterLapLocked.
	lapBytes   uint32
	lapStartAt time.Time

	// cond wakes the goroutines that wait in Read, or in Write for window.
	// Its lock is stateLock. They wait for different things, so each one must
	// look at the state again when it wakes.
	cond sync.Cond

	// sendLock lets only one Write or CloseWrite run at a time, so that the
	// frames of two Writes do not mix and no data follows the FIN. The
	// goroutine that holds it can wait for the peer. Thus the receive
	// goroutine and Close must not lock it.
	sendLock sync.Mutex
}

// newStream returns a Stream with the initial window in each direction. The
// caller adds it to streams.
func newStream(id uint32, s *Session) *Stream {
	stream := Stream{id: id, session: s, sendWindow: initialWindow, fullWindow: initialWindow}
	stream.cond.L = &stream.stateLock
	return &stream
}

// wake wakes the goroutines that wait on cond. Without stateLock, a goroutine
// that has looked at the state and does not wait yet would miss the
// Broadcast.
func (st *Stream) wake() {
	st.stateLock.Lock()
	st.cond.Broadcast()
	st.stateLock.Unlock()
}

// growInitialWindow raises fullWindow from initialWindow to windowSize for a
// new stream and returns the number of bytes that it added. Call it before
// the peer gets that number, because the peer can use the window immediately.
func (st *Stream) growInitialWindow() uint32 {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()

	extra := uint32(windowSize - initialWindow)
	st.fullWindow += extra
	return extra
}

// Write sends p to the peer. It returns when all of p is written to the
// connection, and does not wait until the peer reads the data. When the
// window is empty, Write waits until the peer gives more. More than one Write
// can run at the same time: the bytes of one Write stay together.
//
// Write returns ErrStreamClosed after Close, ErrStreamReset after an RST from
// the peer, ErrWriteClosed after CloseWrite, and ErrSessionClosed after the
// end of the session. If the stream ends while Write runs, Write returns the
// number of bytes that it sent and the error.
func (st *Stream) Write(p []byte) (int, error) {
	st.sendLock.Lock()
	defer st.sendLock.Unlock()

	st.stateLock.Lock()
	err := st.writeErrLocked()
	sentFIN := st.sentFIN
	st.stateLock.Unlock()

	if err != nil {
		return 0, err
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

		// Wait for window. Look at the error each time, also when there is
		// window: Close, an RST and the end of the session must stop a Write
		// that has more frames to send.
		st.stateLock.Lock()
		for {
			err := st.writeErrLocked()
			if err != nil {
				st.stateLock.Unlock()
				return offset, err
			}

			if st.sendWindow > 0 {
				break
			}
			st.cond.Wait()
		}
		// The peer controls sendWindow, and the value can be too large for an
		// int with 32 bits, so compare it as uint32.
		limit := uint32(min(left, maxSendPayload))
		size := int(min(limit, st.sendWindow))
		st.sendWindow -= uint32(size)
		st.stateLock.Unlock()

		h := header{Type: typeData, StreamID: st.id, Length: uint32(size)}
		err := st.session.writeFrame(h, p[offset:offset+size])
		if err != nil {
			return offset, err
		}
		offset += size
	}

	return length, nil
}

// writeErrLocked returns the error that stops Write and CloseWrite, or nil.
// It does not look at sentFIN, because the two methods do different things
// after CloseWrite. The caller must hold stateLock.
func (st *Stream) writeErrLocked() error {
	if st.writeErr != nil {
		return st.writeErr
	}
	if st.session.isEnded() {
		return ErrSessionClosed
	}
	return nil
}

// deliver adds p to unread and wakes the goroutines that wait in Read. It
// drops data that arrives after a FIN, an RST or Close.
//
// After the end of the session deliver, receiveFIN and receiveRST change
// nothing: Read can have returned ErrSessionClosed, and must not return
// something else after that.
func (st *Stream) deliver(p []byte) {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()
	if st.session.isEnded() {
		return
	}
	if st.readErr == nil {
		st.unread.Write(p)
	}

	st.cond.Broadcast()
}

// receiveFIN records that the peer sends no more data, and wakes the
// goroutines that wait in Read.
func (st *Stream) receiveFIN() {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()
	if st.session.isEnded() {
		return
	}
	if st.readErr == nil {
		st.readErr = io.EOF
	}
	st.cond.Broadcast()
}

// receiveRST records that the peer has ended the stream, wakes the goroutines
// that wait, and removes the stream from the session. It drops the data that
// no Read took, but not after a FIN, because then no data is missing.
func (st *Stream) receiveRST() {
	st.stateLock.Lock()
	if st.session.isEnded() {
		st.stateLock.Unlock()
		return
	}

	if st.writeErr != nil {
		st.stateLock.Unlock()
		return
	}

	st.writeErr = ErrStreamReset
	if st.readErr == nil {
		st.readErr = ErrStreamReset
		st.unread = bytes.Buffer{}
	}
	st.cond.Broadcast()
	st.stateLock.Unlock()

	st.session.deleteStream(st.id)
}

// addSendWindow adds the n bytes of a window update from the peer to
// sendWindow. It does not look for an overflow, which only stops the data to
// the peer itself.
func (st *Stream) addSendWindow(n uint32) {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()
	st.sendWindow += n

	st.cond.Broadcast()
}

// fitsWindow reports whether the peer can send n more bytes. If not, the peer
// broke the protocol. A payload that deliver drops uses no window.
func (st *Stream) fitsWindow(n uint32) bool {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()

	return uint32(st.unread.Len())+st.unreturned+n <= st.fullWindow
}

// receiveData reads the payload of a data frame from r. It looks at the
// window first, so that the session does not allocate memory for data that
// the peer had no right to send. It does not hold stateLock while it reads,
// because the payload can take a long time to arrive. An error ends the
// session.
func (st *Stream) receiveData(r io.Reader, length uint32) error {
	if !st.fitsWindow(length) {
		return errProtocol
	}

	payload := st.session.payloadBuf(length)
	_, err := io.ReadFull(r, payload)
	if err != nil {
		return err
	}

	// deliver copies payload, so the next frame can use the memory again.
	st.deliver(payload)

	return nil
}

// Read copies data from the peer into p. It waits until at least one byte is
// available, and can return fewer bytes than len(p).
//
// When the peer has ended its direction, Read returns the data that arrived
// and then io.EOF, also if an RST came after that. After Close Read returns
// ErrStreamClosed, and after an RST from the peer ErrStreamReset; the data
// that no Read took is then lost. After the end of the session Read returns
// the data that arrived and then ErrSessionClosed.
//
// Read also tells the peer that it can send more, so it can wait for the
// connection.
func (st *Stream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}

	n, delta, err := st.read(p)

	// read holds stateLock, so the write is here. Read does not return its
	// error: the bytes in p are good. writeFrame has ended the session, so a
	// later Read returns the error.
	if delta > 0 {
		h := header{Type: typeWindowUpdate, StreamID: st.id, Length: delta}
		st.session.writeFrame(h, nil)
	}
	return n, err
}

// read is the part of Read that needs stateLock. It returns the number of
// bytes that it copied into p, and the number of bytes of window that Read
// must give to the peer.
//
// The second number is 0 after the FIN of the peer. The peer can have closed
// the connection then, and a write that fails would end the session while
// unread still has data.
func (st *Stream) read(p []byte) (int, uint32, error) {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()

	for {
		if st.unread.Len() > 0 {
			n, err := st.unread.Read(p)
			if err != nil {
				return 0, 0, err
			}
			st.unreturned += uint32(n)
			delta := uint32(0)
			if st.unreturned >= minWindowUpdate && st.readErr == nil {
				delta = st.unreturned + st.growAfterLapLocked()
				st.unreturned = 0
			}
			return n, delta, nil
		}
		if st.readErr != nil {
			return 0, 0, st.readErr
		}
		// This check is after readErr, because a peer can close the
		// connection immediately after its FIN, and Read must then return
		// io.EOF.
		if st.session.isEnded() {
			return 0, 0, ErrSessionClosed
		}
		st.cond.Wait()
	}
}

// growAfterLapLocked doubles the window, up to maxWindowSize, when it can be
// too small, and returns the number of bytes that it added. The caller must
// hold stateLock.
//
// A lap is the time in which Read gives back one full window. If it takes
// about one round trip, the window can be the limit. If it takes longer,
// something else is slow, and more window would only make a queue. The first
// lap has no start and looks long.
func (st *Stream) growAfterLapLocked() uint32 {
	st.lapBytes += st.unreturned
	if st.lapBytes < st.fullWindow {
		return 0
	}

	now := time.Now()
	lapTime := now.Sub(st.lapStartAt)
	st.lapStartAt = now
	st.lapBytes = 0

	rtt := time.Duration(st.session.rtt.Load())
	if lapTime >= rtt*3/2 {
		return 0
	}
	// A lap takes one round trip or more, so rtt was too long.
	if lapTime < rtt {
		st.session.rtt.Store(int64(lapTime))
	}

	grow := min(st.fullWindow, maxWindowSize-st.fullWindow)
	st.fullWindow += grow
	return grow
}

// CloseWrite tells the peer that this end sends no more data: the peer reads
// the data that Write sent before, and then io.EOF. Read continues to work.
// CloseWrite waits for a Write that is in progress. A second call does
// nothing and returns nil.
//
// CloseWrite returns ErrStreamClosed after Close, ErrStreamReset after an RST
// from the peer, and ErrSessionClosed after the end of the session, also on a
// second call. It also returns an error if it cannot write to the connection.
func (st *Stream) CloseWrite() error {
	st.sendLock.Lock()
	defer st.sendLock.Unlock()
	st.stateLock.Lock()
	err := st.writeErrLocked()
	if err != nil {
		st.stateLock.Unlock()
		return err
	}

	if st.sentFIN {
		st.stateLock.Unlock()
		return nil
	}

	st.sentFIN = true
	st.stateLock.Unlock()

	h := header{Type: typeWindowUpdate, Flags: flagFIN, StreamID: st.id}
	return st.session.writeFrame(h, nil)
}

// Close ends the stream in the two directions and removes it from the
// session. After it, Read, Write and CloseWrite return ErrStreamClosed, and
// data that no Read took is lost. A Read that waits returns immediately, and
// also a Write that waits for window.
//
// Close sends an RST, so Read and Write on the peer fail. After CloseWrite
// the peer can still read all the data. Close sends nothing and returns nil
// if the two directions have ended, if the peer sent an RST, or if Close ran
// before. It returns an error if it cannot send the RST, and that is
// ErrSessionClosed after the end of the session.
func (st *Stream) Close() error {
	st.stateLock.Lock()
	receivedFIN := st.readErr == io.EOF
	sentFIN := st.sentFIN
	ended := st.writeErr != nil
	if !ended {
		st.writeErr = ErrStreamClosed
	}
	st.readErr = st.writeErr
	st.unread = bytes.Buffer{}
	st.cond.Broadcast()
	st.stateLock.Unlock()

	if ended {
		return nil
	}

	st.session.deleteStream(st.id)

	if receivedFIN && sentFIN {
		return nil
	}

	h := header{Type: typeWindowUpdate, Flags: flagRST, StreamID: st.id}
	return st.session.writeFrame(h, nil)
}

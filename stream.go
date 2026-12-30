package mux

import (
	"bytes"
	"io"
	"sync"
	"time"
)

// Stream is one stream of a Session. It carries bytes in the two directions,
// in order, and each direction ends separately. Each stream must get a Close,
// also after CloseWrite and io.EOF, because Close removes it from its Session.
//
// A stream that no goroutine reads does not stop the other streams.
//
// A Stream has no deadlines. Close stops a Read that waits for data, and a
// Write that waits for the peer to read the stream. Only Session.Close stops a
// Write that waits for the connection. The methods are safe to call at the
// same time from different goroutines.
type Stream struct {
	// id is the stream ID. It does not change.
	id      uint32
	session *Session
	// stateLock protects the fields below it, as far as cond. A goroutine
	// that holds it must not write to the connection or lock another lock, so
	// that the receive goroutine and Close never wait long for it.
	stateLock sync.Mutex
	// unread holds the data that arrived and that Read has not taken yet.
	// Close, an RST and releaseBuffer replace it with an empty one, because
	// Reset would keep the memory.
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

// Read copies data from the peer into p. It waits until at least one byte is
// available, and can return fewer bytes than len(p).
//
// After CloseWrite of the peer, Read returns the data that arrived and then
// io.EOF. If the peer calls Close without CloseWrite, Read returns
// ErrStreamReset, and the data that no Read took is lost. After the end of the
// session Read returns the data that arrived and then ErrSessionClosed.
func (st *Stream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}

	n, delta, err := st.read(p)

	// read holds stateLock, so the write is here. Read does not return its
	// error: the bytes in p are good. writeFrame has ended the session, so a
	// later Read returns the error.
	if delta > 0 {
		st.session.writeFrame(windowUpdate(st.id, 0, delta), nil)
	}
	return n, err
}

// read is the part of Read that needs stateLock. n is the number of bytes that
// it copied into p, and delta is the window that Read must give to the peer.
//
// delta is 0 after the FIN of the peer. The peer can have closed
// the connection then, and a write that fails would end the session while
// unread still has data.
func (st *Stream) read(p []byte) (n int, delta uint32, err error) {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()

	for st.unread.Len() == 0 {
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

	n, _ = st.unread.Read(p) // no error, because unread has data
	st.unreturned += uint32(n)
	if st.unreturned < minWindowUpdate || st.readErr != nil {
		return n, 0, nil
	}

	delta = st.unreturned + st.growAfterLapLocked()
	st.unreturned = 0
	return n, delta, nil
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

// Write sends p to the peer. It returns when all of p is written to the
// connection, which can be before the peer reads it. When the peer has too much
// data that it has not read, Write waits. More than one Write can run at the
// same time: the bytes of one Write stay together.
//
// If the stream ends while Write runs, Write returns the number of bytes that
// it sent and the error.
func (st *Stream) Write(p []byte) (int, error) {
	st.sendLock.Lock()
	defer st.sendLock.Unlock()

	st.stateLock.Lock()
	err := st.writeErrLocked()
	if err == nil && st.sentFIN {
		err = ErrWriteClosed
	}
	st.stateLock.Unlock()
	if err != nil {
		return 0, err
	}

	sent := 0
	for sent < len(p) {
		size, err := st.takeWindow(len(p) - sent)
		if err != nil {
			return sent, err
		}

		h := header{Type: typeData, StreamID: st.id, Length: uint32(size)}
		err = st.session.writeFrame(h, p[sent:sent+size])
		if err != nil {
			return sent, err
		}
		sent += size
	}
	return sent, nil
}

// takeWindow waits for window and takes the part for the next data frame of a
// Write that has left bytes to send. It looks at the error also when there is
// window: Close, an RST and the end of the session must stop that Write.
func (st *Stream) takeWindow(left int) (int, error) {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()

	for {
		if err := st.writeErrLocked(); err != nil {
			return 0, err
		}
		if st.sendWindow > 0 {
			break
		}
		st.cond.Wait()
	}

	// The peer controls sendWindow, and the value can be too large for an
	// int with 32 bits, so compare it as uint32.
	size := min(uint32(min(left, maxSendPayload)), st.sendWindow)
	st.sendWindow -= size
	return int(size), nil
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

// CloseWrite tells the peer that this end sends no more data: the peer reads
// the data that Write sent before, and then io.EOF. Read continues to work.
// CloseWrite waits for a Write that is in progress. A second call does nothing.
func (st *Stream) CloseWrite() error {
	st.sendLock.Lock()
	defer st.sendLock.Unlock()

	st.stateLock.Lock()
	if err := st.writeErrLocked(); err != nil {
		st.stateLock.Unlock()
		return err
	}
	if st.sentFIN {
		st.stateLock.Unlock()
		return nil
	}
	st.sentFIN = true
	st.stateLock.Unlock()

	return st.session.writeFrame(windowUpdate(st.id, flagFIN, 0), nil)
}

// Close ends the stream in the two directions and removes it from the session.
// Data that no Read took is lost, also on the peer. When the peer must get all
// the data, call CloseWrite before Close.
//
// Close does not wait for the connection and always returns nil. A second call
// does nothing.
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

	// With a FIN in each direction, the peer needs no RST.
	if receivedFIN && sentFIN {
		return nil
	}
	if sentFIN && st.session.delayRST(st.id) {
		return nil
	}

	// The connection can be stuck, so do not wait for it. The slot comes last,
	// because the RST makes room in the accept queue of the peer.
	go func() {
		st.session.writeFrame(windowUpdate(st.id, flagRST, 0), nil)
		st.session.releaseOpenSlot(st.id)
	}()
	return nil
}

// receiveData reads the payload of a data frame from r. It looks at the
// window first, so that the session does not allocate memory for data that
// the peer had no right to send. It does not hold stateLock while it reads,
// because the payload can take a long time to arrive. An error ends the
// session.
func (st *Stream) receiveData(r io.Reader, length uint32, fin bool) error {
	if !st.fitsWindow(length) {
		return errProtocol
	}

	payload := st.session.payloadBuf(length)
	_, err := io.ReadFull(r, payload)
	if err != nil {
		return err
	}

	// deliver copies payload, so the next frame can use the memory again.
	st.deliver(payload, fin)
	return nil
}

// fitsWindow reports whether the peer can send n more bytes. If not, the peer
// broke the protocol. A payload that deliver drops uses no window.
func (st *Stream) fitsWindow(n uint32) bool {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()

	return uint32(st.unread.Len())+st.unreturned+n <= st.fullWindow
}

// deliver records the payload and FIN of one frame together. A Read that
// takes the last bytes must also see the FIN to skip the window update.
//
// It drops what comes after a FIN, an RST, Close or the end of the session:
// Read may already have returned an error.
func (st *Stream) deliver(p []byte, fin bool) {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()

	if st.session.isEnded() || st.readErr != nil {
		return
	}
	st.unread.Write(p)
	if fin {
		st.readErr = io.EOF
	}
	st.cond.Broadcast()
}

// receiveRST records that the peer has ended the stream, wakes the goroutines
// that wait, and removes the stream from the session. It drops the data that
// no Read took, but not after a FIN, because then no data is missing.
func (st *Stream) receiveRST() {
	st.stateLock.Lock()
	if st.session.isEnded() || st.writeErr != nil {
		st.stateLock.Unlock()
		return
	}

	st.writeErr = ErrStreamReset
	dropped := st.readErr == nil
	if dropped {
		st.readErr = ErrStreamReset
		st.unread = bytes.Buffer{}
	}
	st.cond.Broadcast()
	st.stateLock.Unlock()

	st.session.deleteStream(st.id)
	if dropped {
		st.session.dropUnaccepted(st)
	}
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

// wake wakes the goroutines that wait on cond. Without stateLock, a goroutine
// that has looked at the state and does not wait yet would miss the
// Broadcast.
func (st *Stream) wake() {
	st.stateLock.Lock()
	st.cond.Broadcast()
	st.stateLock.Unlock()
}

// releaseBuffer frees the memory of unread if it is empty. If not, the stream
// would keep the memory of its largest burst until Close.
func (st *Stream) releaseBuffer() {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()

	if st.unread.Len() == 0 {
		st.unread = bytes.Buffer{}
	}
}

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
//
// Close ends the stream in the two directions immediately. A stream that the
// program does not use any more must get a Close, also after CloseWrite and
// io.EOF: Close is what removes the stream from its Session.
//
// Each direction has a window. The peer can send 1 MiB before Read takes data;
// after that it waits until Read takes data. Thus a stream that no goroutine
// reads holds 1 MiB at most, and does not stop the other streams of the
// session. The window grows, to 4 MiB at most, when it is too small for the
// network, so that a stream is also fast when a round trip takes long. Write
// waits in the same way when the peer does not read, but the peer sets the
// size of that window.
//
// A stream ends with its Session: see Session and ErrSessionClosed.
//
// A Stream is not a net.Conn: it has no deadlines. Close stops a Read that
// waits, and a Write that waits for window. A Write that waits for the
// connection returns when the connection takes its frame, or when the session
// ends.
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
	// the session can always lock stateLock. A goroutine that holds it must
	// not lock another lock.
	stateLock sync.Mutex
	// unread holds the data that arrived from the peer and that Read has not
	// taken yet. Close, and an RST that comes before the FIN, replace it with
	// an empty one to release its memory: the program or acceptQueue can keep
	// the Stream for a long time after that. Reset of the buffer would keep
	// the memory.
	unread bytes.Buffer

	// sentFIN is true after CloseWrite. It stays true.
	sentFIN bool

	// writeErr is the error of Write and CloseWrite when the stream has ended:
	// ErrStreamClosed after Close on this end, or ErrStreamReset after an RST
	// from the peer. The one that comes first sets it, and after that it does
	// not change. sentFIN and the end of the session are not in writeErr: see
	// writeErrLocked.
	writeErr error

	// readErr is the error of Read when unread is empty. It is nil while more
	// data can arrive. A FIN sets it to io.EOF and an RST to ErrStreamReset,
	// and the first of the two stays: an RST after the FIN takes no data away.
	// Close drops unread, so it always replaces readErr, with writeErr.
	readErr error

	// sendWindow is the number of bytes that Write can send before it must
	// wait. Write decreases it, and a window update from the peer increases
	// it.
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

	// cond wakes all the goroutines that wait in Read, and a Write that waits
	// for window. Its lock is stateLock. Each change that such a goroutine
	// waits for comes with a Broadcast, also the end of the session. The
	// goroutines wait for different things, so each one must look at the
	// state again when it wakes.
	cond sync.Cond

	// sendLock lets only one Write or CloseWrite of the stream run at a
	// time. It protects no field. A Write holds it until all its frames are
	// on the connection, so the frames of two Writes do not mix, and no data
	// frame follows the FIN. A goroutine that holds it can wait for the peer
	// and for window, and can lock stateLock. The receive goroutine and Close
	// must not lock sendLock: they cannot wait for a Write.
	sendLock sync.Mutex
}

// newStream returns a Stream of s that has no data and the initial window in
// each direction. The caller adds it to streams. cond needs the address of
// stateLock, so the Stream exists before cond gets its lock.
func newStream(id uint32, s *Session) *Stream {
	stream := Stream{id: id, session: s, sendWindow: initialWindow, fullWindow: initialWindow}
	stream.cond.L = &stream.stateLock
	return &stream
}

// wake wakes the goroutines that wait on cond. The caller must not hold
// stateLock. The lock is necessary: a goroutine that has looked at the state
// and has not started to wait yet holds it, and without the lock it would miss
// the Broadcast and wait with no end.
func (st *Stream) wake() {
	st.stateLock.Lock()
	st.cond.Broadcast()
	st.stateLock.Unlock()
}

// growInitialWindow raises fullWindow from initialWindow to windowSize for a
// new stream and returns the number of bytes that it added. The caller must
// tell the peer that number after this, not before: the peer can send the
// bytes as soon as it knows.
func (st *Stream) growInitialWindow() uint32 {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()

	extra := uint32(windowSize - initialWindow)
	st.fullWindow += extra
	return extra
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

		// Wait for window. Call writeErrLocked each time, also when there is
		// window: Close, an RST and the end of the session wake this
		// goroutine, and they must stop a Write that has more frames to
		// send. There is no such check after the last frame: a Write that
		// has sent all of p did not fail.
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
		// The frame is as large as the three limits let it be. Take its
		// bytes from the window here, and write the frame without stateLock.
		//
		// The peer controls sendWindow, and the value can be larger than
		// an int holds where int has 32 bits. Thus the comparison with
		// sendWindow is in uint32, and only numbers that are not larger
		// than maxSendPayload change type.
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

// writeErrLocked returns the error that stops Write and CloseWrite, or nil. The
// error of the stream comes before the end of the session. sentFIN is not a
// part of it, because after CloseWrite the two methods do different things.
// Read does not use it: it returns data and io.EOF before it looks at the
// session. The caller must hold stateLock.
func (st *Stream) writeErrLocked() error {
	if st.writeErr != nil {
		return st.writeErr
	}
	if st.session.isEnded() {
		return ErrSessionClosed
	}
	return nil
}

// deliver adds p, which arrived from the peer, to unread and wakes the
// goroutines that wait in Read. The caller has asked fitsWindow before.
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
// time. Each of the three calls isEnded with stateLock held, as read does. The
// end of a session is final, so when read has seen the end, each later call of
// the three sees it too.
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
// goroutines that wait in Read. After a FIN, an RST or Close it changes
// nothing. After the end of the session it changes nothing: see deliver.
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

// receiveRST records that the peer has ended the stream in the two
// directions, removes the stream from the session, and wakes the goroutines
// that wait in Read and a Write that waits for window. It does not lock
// sendLock: a Write holds sendLock while it waits, and the receive goroutine
// must not wait for it. A Write that waits for the connection still sends the
// frame that it has taken window for, and sees writeErr after that. The peer
// ignores the frame, because it does not know the stream any more.
//
// If no FIN came before the RST, data can be missing, so receiveRST drops the
// data that no Read took. After a FIN all the data is there, and it stays.
//
// After Close it changes nothing: the first of the two sets writeErr, and
// Close has done the other steps. After the end of the session it changes
// nothing: see deliver.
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

// fitsWindow reports whether a payload of n bytes from the peer fits in the
// window next to the bytes that use it already. If it does not, the peer
// broke the protocol. A payload that deliver drops uses no window.
func (st *Stream) fitsWindow(n uint32) bool {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()

	return uint32(st.unread.Len())+st.unreturned+n <= st.fullWindow
}

// receiveData handles the payload of a data frame from the peer. length is the
// size of the payload, and r continues with its first byte. An error ends the
// session: the peer sent more than the window, or the read failed.
//
// The check of the window is before the read. The session must not allocate
// memory or wait for a payload that the peer had no right to send.
//
// receiveData does not hold stateLock while it reads. The payload can take a
// long time to arrive, and Read, Write and Close of the stream lock stateLock.
// Thus the stream can end during the read, and then deliver drops the payload.
func (st *Stream) receiveData(r io.Reader, length uint32) error {
	if !st.fitsWindow(length) {
		return errProtocol
	}

	payload := st.session.payloadBuf(length)
	_, err := io.ReadFull(r, payload)
	if err != nil {
		return err
	}

	// deliver copies p and does not keep it: the caller uses its memory again for
	// the next frame.
	st.deliver(payload)

	return nil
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
// waits returns the error immediately. But if the peer ended its direction
// before the RST, no data is missing: Read returns the data and io.EOF.
//
// Read also tells the peer that it can send more. It writes that to the
// connection each time the program has read 128 KiB, so Read can wait for the
// connection. If that write fails, the session ends. This Read still returns
// its bytes and a nil error, and a later Read returns the error.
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

	// The write is here and not in read, because read holds stateLock and a
	// write can wait for the peer. Read does not return the error of the
	// write: the bytes in p are good, and more data can be in unread.
	// writeFrame has ended the session, so read reports that when unread is
	// empty.
	if delta > 0 {
		h := header{Type: typeWindowUpdate, StreamID: st.id, Length: delta}
		st.session.writeFrame(h, nil)
	}
	return n, err
}

// read is the part of Read that needs stateLock. It returns the number of
// bytes that it copied into p. It also returns the number of bytes of window
// that Read must give to the peer, which is 0 when no window update is due.
// read counts that window as free before it returns, because the peer can
// send the bytes as soon as it gets the window update.
//
// One window update for minWindowUpdate or more costs less than one for each
// Read. After the FIN of the peer the number is always 0. The peer sends no
// more data, so it needs no window, and it can have closed the connection: a
// write that fails would end the session while unread still has data. read
// makes that decision because readErr needs stateLock.
//
// cond.Wait unlocks stateLock while it waits and locks it again before it
// returns, so the checks in the loop always run with stateLock held.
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
		// The end of the session comes after the data and the FIN. A peer
		// that has sent all its data and its FIN can close the connection
		// immediately, and that stream ended in the usual way.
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
// A lap is the time in which Read gives back one full window. Window needs one
// round trip to come back as data, so after a lap of about that time the
// window can be the limit. After a longer lap something else is slow, and more
// window would only make a queue. The first lap has no start and looks long.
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

	grow := min(st.fullWindow, maxWindowSize-st.fullWindow)
	st.fullWindow += grow
	return grow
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

// Close ends the stream in the two directions. After it, Read, Write and
// CloseWrite return ErrStreamClosed, a Read that waits returns immediately,
// and data that no Read took is dropped. Close removes the stream from the
// session. If the peer sent an RST before Close, the three methods return
// ErrStreamReset.
//
// Close sends an RST, so that the peer stops: Read and Write on the peer
// fail. After CloseWrite only Write on the peer fails, and Read still returns
// all the data. It sends nothing when the peer has nothing to learn: the two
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

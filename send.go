package mux

// writeFrame writes one frame to conn: the header h and then the payload p.
// p is nil for a frame without a payload. For a data frame, the Length of h
// must be the size of p. The two parts go out in one Write. All writes to conn
// go through writeFrame, so the bytes of two frames do not mix. The caller
// must not hold streamsLock or the stateLock of a stream: writeFrame can wait
// until the peer reads.
//
// If the write fails, writeFrame ends the session and returns the error of
// the write. A part of the frame can be on the connection, and then the peer
// cannot find the start of the next frame. The other streams must also learn
// that the connection is of no use. Close locks neither writeLock nor
// largeFrameLock, so writeFrame can call it with the two held.
//
// After the session has ended, writeFrame writes nothing and returns
// ErrSessionClosed. The session has called Close on conn, and io.WriteCloser
// does not say what Write does after Close. writeFrame calls isEnded two
// times. The first check is before the locks: another frame can hold them
// while it waits for the peer, and a frame that cannot go out must not wait
// for it. The second check is after the locks: the session can end while
// writeFrame waits for them. The checks do not stop a write that is in
// progress when the session ends. That write fails when conn closes.
func (s *Session) writeFrame(h header, p []byte) error {
	if s.isEnded() {
		return ErrSessionClosed
	}

	// Hold largeFrameLock until the frame is out. If not, the next large frame
	// would wait for writeLock too, before a small frame that comes now.
	if len(p) > maxSmallPayload {
		s.largeFrameLock <- struct{}{}
		defer func() { <-s.largeFrameLock }()
	}

	s.writeLock <- struct{}{}
	defer func() { <-s.writeLock }()

	if s.isEnded() {
		return ErrSessionClosed
	}

	hBytes := h.encode()
	s.writeBuf = append(s.writeBuf[:0], hBytes[:]...)
	s.writeBuf = append(s.writeBuf, p...)
	_, err := s.conn.Write(s.writeBuf)
	if err != nil {
		s.Close()
	}
	return err
}

// enqueue puts h in sendQueue and does not wait. writeQueued writes it. It
// returns false if the queue is full, and then the caller must end the
// session. To drop the frame and continue is not possible: the peer would wait
// for the reply to its ping, or use a stream that this end does not have.
func (s *Session) enqueue(h header) bool {
	select {
	case s.sendQueue <- h:
		return true
	default:
		return false
	}
}

// writeQueued writes the frames in sendQueue to conn, in order, until the
// session ends. It is a goroutine of its own because a write can wait until
// the peer reads. The select has no default case: the goroutine must wait when
// it has nothing to do.
//
// The two cases can be ready at the same time, and then select takes one at
// random. A reply after the end of the session does no harm, because
// writeFrame does not write it. writeQueued does not look at the error of
// writeFrame: a write that fails ends the session, and that closes
// closedEvent.
func (s *Session) writeQueued() {
	for {
		select {
		case <-s.closedEvent:
			return
		case h := <-s.sendQueue:
			s.writeFrame(h, nil)
		}
	}
}

// replyPing queues the reply to a ping. length is the Length of the ping. It
// is not a size but a value that the peer chose, and the reply has the same
// one: it tells the peer which ping the reply is for. The result is that of
// enqueue.
func (s *Session) replyPing(length uint32) bool {
	h := header{Type: typePing, Flags: flagACK, StreamID: 0, Length: length}
	return s.enqueue(h)
}

// refuseStream queues an RST for a stream from the peer that the session does
// not accept. The result is that of enqueue.
func (s *Session) refuseStream(id uint32) bool {
	h := header{Type: typeWindowUpdate, Flags: flagRST, StreamID: id}
	return s.enqueue(h)
}

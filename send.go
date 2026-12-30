package mux

import (
	"io"
	"time"
)

// writeFrame writes one frame to conn in one Write: the header h and the
// payload p, which can be nil. All writes to conn go through it. It can wait
// until the peer reads, so the caller must not hold streamsLock or a
// stateLock.
//
// If the write fails, a part of the frame can be on the connection, so
// writeFrame ends the session. After the end of the session it writes nothing
// and returns ErrSessionClosed, also when that end stops a write.
func (s *Session) writeFrame(h header, p []byte) error {
	if s.isEnded() {
		return ErrSessionClosed
	}

	// Hold largeFrameLock until the frame is out. If not, the next large
	// frame would wait for writeLock before a small frame that comes now.
	if len(p) > maxSmallPayload {
		s.largeFrameLock <- struct{}{}
		defer func() { <-s.largeFrameLock }()
	}

	s.writeLock <- struct{}{}
	defer func() { <-s.writeLock }()

	// The session can end while this frame waits for the locks.
	if s.isEnded() {
		return ErrSessionClosed
	}

	hBytes := h.encode()
	s.writeBuf = append(s.writeBuf[:0], hBytes[:]...)
	s.writeBuf = append(s.writeBuf, p...)
	n, err := s.conn.Write(s.writeBuf)
	if err == nil && n < len(s.writeBuf) {
		err = io.ErrShortWrite
	}
	if err != nil {
		if s.isEnded() {
			return ErrSessionClosed
		}
		s.Close()
	}
	return err
}

// enqueue puts h in sendQueue for writeQueued. If the queue is full, it waits
// up to enqueueTimeout, so the caller must not hold a lock. After an error the
// caller must end the session, because the peer would wait for a frame that
// never comes.
func (s *Session) enqueue(h header) error {
	select {
	case s.sendQueue <- h:
		return nil
	case <-s.closedEvent:
		return ErrSessionClosed
	case <-time.After(enqueueTimeout):
		return errSendQueueFull
	}
}

// writeQueued writes the frames in sendQueue to conn until the session ends.
// It ignores the error of writeFrame, because a write that fails ends the
// session.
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

// replyPing queues the reply to a ping. The reply has the same length, which
// tells the peer which ping it is for.
func (s *Session) replyPing(length uint32) error {
	return s.enqueue(header{Type: typePing, Flags: flagACK, Length: length})
}

// refuseStream queues an RST for a stream from the peer that the session does
// not accept.
func (s *Session) refuseStream(id uint32) error {
	return s.enqueue(windowUpdate(id, flagRST, 0))
}

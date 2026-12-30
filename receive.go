package mux

import (
	"io"
	"time"
)

// receive reads frames from conn until the session ends. No other goroutine
// reads, and no stream gets data while this one waits. Thus it must not write
// to conn, or lock writeLock or a sendLock. What it wants to send goes to
// sendQueue, and it waits only when that queue is full.
//
// Each method that handles a frame returns an error when the session must
// end.
func (s *Session) receive() {
	defer s.Close()
	ar := activityReader{r: s.conn, unansweredPings: &s.unansweredPings}
	var hBytes [headerSize]byte

	for {
		h, err := readHeader(&ar, &hBytes)
		if err != nil {
			return
		}

		switch h.Type {
		case typeGoAway:
			err = s.receiveGoAway(h)
		case typePing:
			err = s.receivePing(h)
		default:
			err = s.receiveStreamFrame(&ar, h)
		}

		if err != nil {
			return
		}
	}
}

// receiveStreamFrame handles a data frame or a window update. h is its
// header, and r continues after the header. One frame can have more than one
// flag and also a payload, so the order of the steps is important.
func (s *Session) receiveStreamFrame(r io.Reader, h header) error {
	// ID 0 means the session, not a stream.
	if h.StreamID == 0 {
		return errProtocol
	}

	s.receiveAnswer(h)

	// The peer sets Length, so look at it before the stream opens and before
	// the allocation. On a window update it is not a size.
	if h.Type == typeData && h.Length > maxWindowSize {
		return errProtocol
	}

	if h.has(flagSYN) {
		if err := s.receiveSYN(h); err != nil {
			return err
		}
	}

	// Find the stream one time, before the read of the payload: a stream that
	// Open adds during the read must not get this frame.
	s.streamsLock.Lock()
	stream := s.streams[h.StreamID]
	s.streamsLock.Unlock()

	// The session refused the stream, or the stream has ended. Read the
	// payload, because the next header starts after it. Send no RST: the two
	// ends could answer each other without end.
	if stream == nil {
		if h.Type == typeData {
			if _, err := io.CopyN(io.Discard, r, int64(h.Length)); err != nil {
				return err
			}
		}
		return nil
	}

	// RST comes before the payload, because Read must not wait for data that
	// it will not return.
	if h.has(flagRST) {
		stream.receiveRST()
	}

	fin := h.has(flagFIN)
	if h.Type == typeData {
		return stream.receiveData(r, h.Length, fin)
	}

	stream.addSendWindow(h.Length)
	if fin {
		stream.deliver(nil, true)
	}
	return nil
}

// receiveGoAway handles a GoAway frame. With code 0 the peer accepts no new
// streams, and the open streams continue. Each other code reports an error
// and ends the session.
func (s *Session) receiveGoAway(h header) error {
	if h.Length != 0 {
		return errPeerError
	}
	s.goAwayOnce.Do(func() {
		close(s.goAwayEvent)
	})
	return nil
}

// receivePing handles a ping. SYN asks for a reply. ACK is the reply to a
// ping of this end, and the first one sets rtt.
func (s *Session) receivePing(h header) error {
	if h.has(flagACK) && s.rtt.Load() == 0 {
		s.rtt.Store(int64(time.Since(s.firstPingAt)))
	}
	if h.has(flagSYN) {
		return s.replyPing(h.Length)
	}
	return nil
}

// receiveAnswer handles the first frame for a stream from Open. Each frame is
// an answer, because some peers leave the ACK out.
func (s *Session) receiveAnswer(h header) {
	needsRST := s.releaseOpenSlot(h.StreamID)
	if needsRST && !h.has(flagFIN|flagRST) {
		go s.writeFrame(windowUpdate(h.StreamID, flagRST, 0), nil)
	}
}

// receiveSYN adds a stream that the peer opens, or refuses it with an RST if
// acceptQueue is full.
func (s *Session) receiveSYN(h header) error {
	// The client opens odd IDs and the server even IDs.
	if (h.StreamID&1 == 0) == s.isServer {
		return errProtocol
	}

	switch err := s.addAcceptStream(h.StreamID); err {
	case nil:
		s.wakeAccept()
		return nil
	case errAcceptQueueFull:
		return s.refuseStream(h.StreamID)
	default:
		return err
	}
}

// addAcceptStream puts a new stream in streams and in acceptQueue. It holds
// streamsLock for the two steps, because the program can take the stream from
// the queue and close it immediately, and Close must find it in streams.
func (s *Session) addAcceptStream(id uint32) error {
	s.streamsLock.Lock()
	defer s.streamsLock.Unlock()

	if s.isEnded() {
		return ErrSessionClosed
	}

	// The peer must not open the same stream twice.
	if s.streams[id] != nil {
		return errProtocol
	}

	if len(s.acceptQueue) == acceptBacklog {
		return errAcceptQueueFull
	}

	stream := newStream(id, s)
	s.streams[id] = stream
	s.acceptQueue = append(s.acceptQueue, stream)
	return nil
}

// payloadBuf returns n bytes of readBuf for one payload. They can hold old
// data, and the next call returns the same memory. Only the receive goroutine
// can call it.
func (s *Session) payloadBuf(n uint32) []byte {
	if uint32(cap(s.readBuf)) < n {
		s.readBuf = make([]byte, n)
	}
	return s.readBuf[:n]
}

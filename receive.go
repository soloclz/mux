package mux

import (
	"io"
	"time"
)

// receive reads frames from conn until the session ends. No other goroutine
// reads, and no stream gets data while this one waits. Thus it must not write
// to conn, lock writeLock or a sendLock, or wait for space in a queue. What
// it wants to send goes to sendQueue.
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

	if h.Flags&(flagACK|flagRST) != 0 {
		s.receiveAnswer(h)
	}

	// The peer sets Length, so look at it before the stream opens and before
	// the allocation. On a window update it is not a size.
	if h.Type == typeData && h.Length > maxWindowSize {
		return errProtocol
	}

	if h.Flags&flagSYN != 0 {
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
	if h.Flags&flagRST != 0 {
		stream.receiveRST()
	}

	if h.Type == typeWindowUpdate {
		stream.addSendWindow(h.Length)
	}

	if h.Type == typeData {
		if err := stream.receiveData(r, h.Length); err != nil {
			return err
		}
	}

	// FIN comes after the payload of its frame.
	if h.Flags&flagFIN != 0 {
		stream.receiveFIN()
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
	if h.Flags&flagSYN != 0 {
		if !s.replyPing(h.Length) {
			return errSendQueueFull
		}
	}

	if h.Flags&flagACK != 0 && s.rtt.Load() == 0 {
		s.rtt.Store(int64(time.Since(s.firstPingAt)))
	}

	return nil
}

// receiveAnswer handles an ACK or an RST, the two answers to a stream from
// Open. The first answer gives the slot of the stream back. That does not
// wait, because each ID in unansweredOpens has one element in openSlots.
func (s *Session) receiveAnswer(h header) {
	s.streamsLock.Lock()
	defer s.streamsLock.Unlock()

	if s.unansweredOpens[h.StreamID] {
		delete(s.unansweredOpens, h.StreamID)
		<-s.openSlots
	}
}

// receiveSYN puts a stream that the peer opens in acceptQueue and in streams,
// or refuses it with an RST if the queue is full. It holds streamsLock for
// the two steps, because the program can take the stream from the queue and
// close it immediately, and Close must find it in streams.
func (s *Session) receiveSYN(h header) error {
	// The client opens odd IDs and the server even IDs.
	if (h.StreamID&1 == 0) == s.isServer {
		return errProtocol
	}

	s.streamsLock.Lock()
	defer s.streamsLock.Unlock()

	// The peer must not open the same stream twice.
	if s.streams[h.StreamID] != nil {
		return errProtocol
	}

	stream := newStream(h.StreamID, s)
	select {
	case s.acceptQueue <- stream:
		s.streams[h.StreamID] = stream
	default:
		if !s.refuseStream(h.StreamID) {
			return errSendQueueFull
		}
	}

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

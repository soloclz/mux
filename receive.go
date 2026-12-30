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

	// Each frame is an answer, because some peers leave the ACK out.
	if s.releaseOpenSlot(h.StreamID) && h.Flags&(flagRST|flagFIN) == 0 {
		go s.writeFrame(header{Type: typeWindowUpdate, Flags: flagRST, StreamID: h.StreamID}, nil)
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

	fin := h.Flags&flagFIN != 0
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

// releaseOpenSlot gives the slot of a stream from Open back, if it has one.
// It does not wait: each ID in unansweredOpens has one element in openSlots.
// It returns true if the caller must send the RST that delayRST held back.
func (s *Session) releaseOpenSlot(id uint32) bool {
	s.streamsLock.Lock()
	defer s.streamsLock.Unlock()

	needsRST, ok := s.unansweredOpens[id]
	if ok {
		delete(s.unansweredOpens, id)
		<-s.openSlots
	}

	return needsRST
}

// delayRST holds the RST of Close back until the peer answers the stream: a
// peer can send no answer after an RST. It returns false if the peer has
// answered.
func (s *Session) delayRST(id uint32) bool {
	s.streamsLock.Lock()
	defer s.streamsLock.Unlock()

	_, ok := s.unansweredOpens[id]
	if ok {
		s.unansweredOpens[id] = true
	}
	return ok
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

	if s.isEnded() {
		return ErrSessionClosed
	}

	// The peer must not open the same stream twice.
	if s.streams[h.StreamID] != nil {
		return errProtocol
	}

	if len(s.acceptQueue) == acceptBacklog {
		if !s.refuseStream(h.StreamID) {
			return errSendQueueFull
		}
	} else {
		stream := newStream(h.StreamID, s)
		s.streams[h.StreamID] = stream
		s.acceptQueue = append(s.acceptQueue, stream)
		s.wakeAccept()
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

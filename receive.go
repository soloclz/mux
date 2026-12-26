package mux

import (
	"io"
	"time"
)

// receive reads frames from conn. It queues the streams that the peer opens,
// gives the payload of each data frame to its stream, and tells a stream when
// the peer has sent a window update, its FIN or its RST. It never writes to
// conn, never locks writeLock or the sendLock of a stream, and never waits for
// space in acceptQueue or sendQueue, so it always goes back to reading.
// Only this goroutine reads: while it waits, no stream gets data. What it
// wants to send goes to sendQueue.
//
// Each method that handles a frame returns an error when the session must end:
// a read failed, the peer broke the protocol or reported an error, or
// sendQueue is full. Then receive returns and ends the session with Close.
// When Close runs first, the read fails because conn is closed, and receive
// returns in the same way.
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

// receiveStreamFrame handles a data frame or a window update, the two types of
// frame that are for a stream. h is the header of the frame, and r continues
// with the first byte after the header. If the result is nil, the payload has
// been read, and r continues with the next header.
//
// One frame can have more than one flag, and also a payload. The order of the
// steps decides what such a frame does.
func (s *Session) receiveStreamFrame(r io.Reader, h header) error {
	// ID 0 means the session, not a stream.
	if h.StreamID == 0 {
		return errProtocol
	}

	if h.Flags&(flagACK|flagRST) != 0 {
		s.receiveAnswer(h)
	}

	// The peer sets Length. On a data frame it is the size of the
	// payload. Do the check before the stream opens and before the
	// allocation. On a window update Length is not a size, so it has no
	// limit here.
	if h.Type == typeData && h.Length > maxWindowSize {
		return errProtocol
	}

	if h.Flags&flagSYN != 0 {
		if err := s.receiveSYN(h); err != nil {
			return err
		}
	}

	// Find the stream of the frame one time, after the block that opens
	// a stream and before the read of the payload. The read can wait, and
	// a stream that Open adds during that time must not get this payload
	// or this FIN. stream is nil if the stream is not known: the peer
	// never opened it, the session refused it, or Close or an RST removed
	// it.
	s.streamsLock.Lock()
	stream := s.streams[h.StreamID]
	s.streamsLock.Unlock()

	// Nothing in the frame has an effect on a stream that is not known. An
	// RST gets no reply: a reply with RST could make the two ends answer each
	// other without end. But the payload must be read, because the next
	// header starts after it. Its size has the limit above.
	if stream == nil {
		if h.Type == typeData {
			if _, err := io.CopyN(io.Discard, r, int64(h.Length)); err != nil {
				return err
			}
		}
		return nil
	}

	// RST can be on a window update or on a data frame. It ends the
	// stream when the header arrives, so this is before the read of the
	// payload: Read must not wait for a payload that it will not return,
	// and must not return it.
	if h.Flags&flagRST != 0 {
		stream.receiveRST()
	}

	// On a window update, Length is the number of bytes that the peer
	// lets this end send in addition. The frame can also have SYN or ACK.
	// The Length of a data frame is not window.
	if h.Type == typeWindowUpdate {
		stream.addSendWindow(h.Length)
	}

	if h.Type == typeData {
		if err := stream.receiveData(r, h.Length); err != nil {
			return err
		}
	}

	// FIN can also be on the two types of frame. The payload of the
	// frame comes before the end of the data, so this is after the block
	// for data frames.
	if h.Flags&flagFIN != 0 {
		stream.receiveFIN()
	}

	return nil
}

// receiveGoAway handles a GoAway frame: the peer accepts no new streams. Length
// is the reason. With code 0 the open streams continue, and Open returns
// ErrGoAway until the session ends. Each other code, also one that the
// specification does not have, reports an error, and the session ends. The
// flags and the stream ID have no meaning. The peer can send more than one
// GoAway, and a second close of goAwayEvent would panic.
func (s *Session) receiveGoAway(h header) error {
	if h.Length != 0 {
		return errPeerError
	}
	s.goAwayOnce.Do(func() {
		close(s.goAwayEvent)
	})
	return nil
}

// receivePing handles a ping. SYN asks for a reply; it opens no stream. ACK is
// a reply to a ping of this end: the first one gives rtt, and for the others
// there is nothing to do, because activityReader has recorded that something
// arrived. The stream ID of a ping has no meaning.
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

// receiveAnswer handles an ACK or an RST: the two are the answer of the peer to
// a stream from Open. The first answer for a stream gives its slot back. The
// stream does not have to be in streams, because Close can have removed it. The
// receive from openSlots does not wait, because the ID was in
// unansweredOpens.
func (s *Session) receiveAnswer(h header) {
	s.streamsLock.Lock()
	defer s.streamsLock.Unlock()

	if s.unansweredOpens[h.StreamID] {
		delete(s.unansweredOpens, h.StreamID)
		<-s.openSlots
	}
}

// receiveSYN handles a SYN: the peer opens a stream. It puts the stream in
// acceptQueue and in streams. If the queue is full, it refuses the stream with
// an RST and does not keep it, and the rest of the frame is then for a stream
// that is not known.
//
// Accept can take the stream as soon as it is in the queue, and the program can
// Close it immediately. Close removes the stream from streams, so the stream
// must be there before Close can run. Thus the two steps are together with
// streamsLock held. The select does not wait, because it has a default case.
func (s *Session) receiveSYN(h header) error {
	// The client opens odd IDs and the server even IDs, so a stream from the
	// peer has an ID of the other kind than our own.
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

// payloadBuf returns n bytes of readBuf for the payload of one data frame. The
// bytes can hold old data, so the caller must fill all of them. Only the
// receive goroutine can call it, and the next call returns the same memory.
func (s *Session) payloadBuf(n uint32) []byte {
	if uint32(cap(s.readBuf)) < n {
		s.readBuf = make([]byte, n)
	}
	return s.readBuf[:n]
}

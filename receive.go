package mux

import "io"

// receive reads frames from conn. It queues the streams that the peer opens,
// gives the payload of each data frame to its stream, and tells a stream when
// the peer has sent a window update, its FIN or its RST. It never writes to
// conn, never locks writeLock or the sendLock of a stream, and never waits for
// space in acceptQueue or sendQueue, so it always goes back to reading.
// Only this goroutine reads: while it waits, no stream gets data. What it
// wants to send goes to sendQueue.
//
// It returns when a read fails, when the peer breaks the protocol or reports
// an error, or when sendQueue is full, and then it ends the session with
// Close. When Close runs first, the read fails because conn is closed, and
// receive returns in the same way.
func (s *Session) receive() {
	defer s.Close()
	pr := payloadReader{r: s.conn, unansweredPings: &s.unansweredPings}

	for {
		var hBytes [headerSize]byte
		_, err := io.ReadFull(&pr, hBytes[:])
		if err != nil {
			return
		}
		h, err := decodeHeader(hBytes)
		if err != nil {
			return
		}

		// The peer accepts no new streams. Length is the reason. With code 0
		// the open streams continue. Each other code, also one that the
		// specification does not have, reports an error, and the session ends.
		// The flags and the stream ID have no meaning.
		if h.Type == typeGoAway {
			if h.Length != 0 {
				return
			}
			s.goAwayEventOnce.Do(func() {
				close(s.goAwayEvent)
			})
		}

		// On a ping, SYN asks for a reply; it opens no stream. A ping without
		// SYN is a reply to a ping of this end. payloadReader has recorded that
		// something arrived, and there is nothing more to do. The stream ID of
		// a ping has no meaning.
		if h.Type == typePing && h.Flags&flagSYN != 0 {
			if !s.replyPing(h.Length) {
				return
			}
		}

		// Ping and GoAway frames are for the session, not for a stream. They
		// have no payload, so the next header follows.
		if h.Type != typeData && h.Type != typeWindowUpdate {
			continue
		}

		// From here the frame is for a stream. ID 0 means the session, so
		// the frame breaks the protocol.
		if h.StreamID == 0 {
			return
		}

		// ACK and RST are the answer of the peer to a stream from Open. The
		// first one gives the slot of the stream back. The stream does not
		// have to be in streams: Close can have removed it. The receive from
		// openSlots does not wait, because the ID was in unanswered.
		if h.Flags&(flagACK|flagRST) != 0 {
			s.streamsLock.Lock()
			if s.unanswered[h.StreamID] {
				delete(s.unanswered, h.StreamID)
				<-s.openSlots
			}
			s.streamsLock.Unlock()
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

			// Accept can take the stream as soon as it is in the queue, and
			// the program can Close it immediately. Close removes the stream
			// from streams, so the stream must be there before Close can run.
			// Thus the two steps are together with streamsLock held. The
			// select does not wait, because it has a default case.
			//
			// If the queue is full, the session refuses the stream with an
			// RST and does not keep it. The rest of the frame is then for a
			// stream that is not known: a data frame still has a payload
			// that the code below must read.
			stream := newStream(h.StreamID, s)
			select {
			case s.acceptQueue <- stream:
				s.streams[h.StreamID] = stream
			default:
				// Unlock before the return: the deferred Close locks
				// streamsLock.
				if !s.replyRST(h.StreamID) {
					s.streamsLock.Unlock()
					return
				}
			}
			s.streamsLock.Unlock()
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
			_, err := io.ReadFull(&pr, buf)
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

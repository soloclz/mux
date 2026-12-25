package mux

import (
	"testing"
)

// The peer sends a go away frame when it accepts no new streams. Its Length
// is a code. With code 0 the streams that are open continue. The other codes
// report an error, and the peer ends the session.

// goAway returns a go away frame.
func goAway(code uint32) header {
	return header{Type: typeGoAway, Length: code}
}

// TestGoAway checks Open after a go away frame with code 0: it returns
// ErrGoAway and sends nothing.
func TestGoAway(t *testing.T) {
	for _, r := range roles {
		t.Run(r.name, func(t *testing.T) {
			conn, p := newPeer(t)
			s := r.new(conn)

			// The bytes that hashicorp/yamux sends for its GoAway method.
			p.writeBytes([]byte{0, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})
			p.sync()
			// Many calls: a check that sees the go away only sometimes, or
			// a call that fails and still counts as a stream without an
			// answer, does not pass.
			for range acceptBacklog + 10 {
				expectErr(t, "Open after a go away", start(s.Open), ErrGoAway)
			}
			p.expectQuiet("after a go away")
		})
	}
	// The peer controls how many frames it sends.
	t.Run("two times", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		p.write(goAway(0))
		p.write(goAway(0))
		p.write(ping(1))
		p.expectFrame(pingReply(1))
		expectErr(t, "Open after a go away", start(s.Open), ErrGoAway)
	})
	t.Run("the session continues", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		p.write(goAway(0))
		p.writeData(1, []byte("hello"))
		expectData(t, st, []byte("hello"))
		w := startWrite(st, []byte("world"))
		p.readData(1, 5)
		awaitWrite(t, w, []byte("world"))
		// The peer accepts no new streams, but it can still open them.
		for i := range uint32(20) {
			acceptStream(t, s, p, 2+2*i)
		}
		p.write(ping(1))
		p.expectFrame(pingReply(1))
	})
	// The spec says that a go away has stream ID 0. The session looks at the
	// code only, so the flags and the ID change no stream.
	t.Run("flags and a stream ID", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		p.write(header{Type: typeGoAway, Flags: flagSYN | flagFIN | flagRST, StreamID: 1})
		p.writeData(1, []byte("hello"))
		expectData(t, st, []byte("hello"))
		expectErr(t, "Open after a go away", start(s.Open), ErrGoAway)
	})
	t.Run("end of the session", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		p.write(goAway(0))
		p.sync()
		closeSession(t, s)
		for range 50 {
			expectErr(t, "Open after the end", start(s.Open), ErrSessionClosed)
		}
	})
}

// TestGoAwayOpenWaits checks an Open that waits because 256 streams have no
// answer. A go away wakes it: no stream can open any more, whatever the peer
// answers.
func TestGoAwayOpenWaits(t *testing.T) {
	conn, p := newPeer(t)
	s := Client(conn)
	fillOpen(t, s, p)

	var opens []<-chan result[*Stream]
	for range 3 {
		opens = append(opens, start(s.Open))
	}
	waiting(t, "Open with 256 streams that have no answer", opens...)

	p.write(goAway(0))
	for _, open := range opens {
		expectErr(t, "Open that waits", open, ErrGoAway)
	}
	p.write(ack(1))
	p.expectQuiet("after a go away")
}

// TestGoAwayConcurrent sends a go away while many goroutines call Open. It is
// mainly for the race detector.
func TestGoAwayConcurrent(t *testing.T) {
	for range 20 {
		conn, p := newPeer(t)
		s := Client(conn)
		p.acceptAll()

		var calls []<-chan result[*Stream]
		for range 8 {
			calls = append(calls, start(func() (*Stream, error) {
				for {
					if _, err := s.Open(); err != nil {
						return nil, err
					}
				}
			}))
		}
		p.write(goAway(0))
		for _, c := range calls {
			expectErr(t, "Open", c, ErrGoAway)
		}
	}
}

// TestGoAwayError checks a go away with a code that is not 0. It ends the
// session, in the same way as each other cause of the end.
func TestGoAwayError(t *testing.T) {
	codes := []struct {
		name string
		code uint32
	}{
		{"protocol error", 1},
		{"internal error", 2},
		{"code that the spec does not have", 3},
	}
	for _, c := range codes {
		t.Run(c.name, func(t *testing.T) {
			conn, p := newPeer(t)
			s := Client(conn)
			st := openStream(t, s, p, 1)
			accept := start(s.Accept)

			p.writeData(1, []byte("hello"))
			p.write(goAway(c.code))
			p.expectEnd()
			expectErr(t, "Accept", accept, ErrSessionClosed)
			expectErr(t, "Open", start(s.Open), ErrSessionClosed)
			expectData(t, st, []byte("hello"))
			expectErr(t, "Read", startRead(st, 1), ErrSessionClosed)
		})
	}
}

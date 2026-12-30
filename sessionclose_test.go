package mux

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// closeSession calls s.Close. It fails the test if Close does not return in
// time or returns an error.
func closeSession(t *testing.T, s *Session) {
	t.Helper()
	await(t, "Close of the session", start(func() (struct{}, error) { return struct{}{}, s.Close() }))
}

// expectEnd fails the test if the session sends anything before it closes the
// connection, or does not close the connection in time.
func (p *peer) expectEnd() {
	p.t.Helper()
	p.conn.SetReadDeadline(time.Now().Add(wait))
	var b [headerSize]byte
	n, err := p.conn.Read(b[:])
	if errors.Is(err, os.ErrDeadlineExceeded) {
		p.t.Fatalf("the session did not close the connection within %v", wait)
	}
	if n != 0 || err != io.EOF {
		p.t.Fatalf("the session sent % x before it closed the connection (err: %v), want nothing", b[:n], err)
	}
}

// expectOneClose fails the test if the session does not call Close on conn
// in time, or calls it more than one time. The session can call Close from
// its receive goroutine, so the test waits for the first call. Then it waits
// a moment more for a second call that must not come. conn must come from
// newPeer or newConnPair.
func expectOneClose(t *testing.T, conn io.ReadWriteCloser) {
	t.Helper()
	closes := &conn.(*exclusiveConn).closes
	for deadline := time.Now().Add(wait); closes.Load() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the session did not call Close on the connection within %v", wait)
		}
	}
	time.Sleep(quiet)
	if n := closes.Load(); n != 1 {
		t.Fatalf("the session called Close on the connection %d times, want 1", n)
	}
}

// breakConn ends conn as a network failure does: the test closes it, not the
// session. conn must come from newPeer or newConnPair.
func breakConn(conn io.ReadWriteCloser) {
	conn.(*exclusiveConn).Conn.Close()
}

// expectFailed fails the test if the call does not return in time or returns
// no error. Use it for a call that was in progress when the session ended:
// which error it returns is not specified.
func expectFailed[T any](t *testing.T, what string, ch <-chan result[T]) {
	t.Helper()
	select {
	case r := <-ch:
		if r.err == nil {
			t.Fatalf("%s returned (%v, nil), want an error", what, r.v)
		}
	case <-time.After(wait):
		t.Fatalf("%s did not return within %v, want an error", what, wait)
	}
}

// TestSessionClose checks what Close of a session does to the connection: it
// closes the connection and sends nothing. The session calls Close on the
// connection one time only, also when the receive goroutine sees the end of
// the connection at the same time.
func TestSessionClose(t *testing.T) {
	t.Run("closes the connection", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		closeSession(t, s)
		p.expectEnd()
		expectOneClose(t, conn)
	})
	t.Run("Close two times", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		closeSession(t, s)
		closeSession(t, s)
		p.expectEnd()
		expectOneClose(t, conn)
	})
	t.Run("Close from many goroutines", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		var calls []<-chan result[struct{}]
		for range 8 {
			calls = append(calls, start(func() (struct{}, error) { return struct{}{}, s.Close() }))
		}
		for _, c := range calls {
			await(t, "Close of the session", c)
		}
		p.expectEnd()
		expectOneClose(t, conn)
	})
	t.Run("Close after the peer closed the connection", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		p.conn.Close()
		expectOneClose(t, conn)
		closeSession(t, s)
		expectOneClose(t, conn)
	})
	// The peer has read a part of the SYN, so Open is in a Write to the
	// connection. Close must not wait for that Write: it is the call that
	// ends it.
	t.Run("Close while a frame waits for the peer", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		open := start(s.Open)
		p.conn.SetReadDeadline(time.Now().Add(wait))
		if _, err := io.ReadFull(p.conn, make([]byte, 4)); err != nil {
			t.Fatalf("read the start of the SYN: %v", err)
		}
		waiting(t, "Open", open)

		closeSession(t, s)
		expectErr(t, "Open", open, ErrSessionClosed)
		expectOneClose(t, conn)
	})
}

// TestSessionCloseOpen checks that Open returns ErrSessionClosed after Close
// of the session.
func TestSessionCloseOpen(t *testing.T) {
	for _, role := range roles {
		t.Run(role.name, func(t *testing.T) {
			conn, p := newPeer(t)
			s := role.new(conn)

			closeSession(t, s)
			for range 2 {
				expectErr(t, "Open", start(s.Open), ErrSessionClosed)
			}
			p.expectEnd()
		})
	}

	// Close of the connection can take time: on a WebSocket it can wait for
	// a write deadline. An Open that starts in that time must already see
	// the end of the session. If it does not, it sends a SYN on a connection
	// that the session is closing.
	t.Run("Open while Close waits for the connection", func(t *testing.T) {
		inner, _ := newPeer(t)
		conn := newSlowCloseConn(t, inner)
		s := Client(conn)

		closed := start(func() (struct{}, error) { return struct{}{}, s.Close() })
		select {
		case <-conn.entered:
		case <-time.After(wait):
			t.Fatalf("the session did not call Close on the connection within %v", wait)
		}
		expectErr(t, "Open", start(s.Open), ErrSessionClosed)

		conn.release()
		await(t, "Close of the session", closed)
		expectOneClose(t, inner)
	})
}

// TestSessionCloseAccept checks that Close of a session wakes each Accept
// that waits, and that Accept returns ErrSessionClosed after it.
func TestSessionCloseAccept(t *testing.T) {
	t.Run("Accept that waits", func(t *testing.T) {
		conn, _ := newPeer(t)
		s := Client(conn)

		accept := start(s.Accept)
		waiting(t, "Accept", accept)
		closeSession(t, s)
		expectErr(t, "Accept", accept, ErrSessionClosed)
	})
	t.Run("three Accepts that wait", func(t *testing.T) {
		conn, _ := newPeer(t)
		s := Client(conn)

		accepts := []<-chan result[*Stream]{start(s.Accept), start(s.Accept), start(s.Accept)}
		waiting(t, "Accept", accepts...)
		closeSession(t, s)
		for _, accept := range accepts {
			expectErr(t, "Accept", accept, ErrSessionClosed)
		}
	})
	t.Run("Accept after Close", func(t *testing.T) {
		conn, _ := newPeer(t)
		s := Client(conn)

		closeSession(t, s)
		for range 2 {
			expectErr(t, "Accept", start(s.Accept), ErrSessionClosed)
		}
	})
	// The streams in the queue have ended with the session. Accept returns
	// the error each time, not a stream on some of the calls.
	t.Run("Accept after Close with streams in the queue", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		p.write(syn(2))
		p.write(syn(4))
		p.sync()
		closeSession(t, s)
		for range 20 {
			expectErr(t, "Accept", start(s.Accept), ErrSessionClosed)
		}
		p.expectEnd()
	})
}

// TestSessionCloseRead checks that Close of a session wakes each Read that
// waits on one of its streams, and that Read returns ErrSessionClosed after
// it.
func TestSessionCloseRead(t *testing.T) {
	t.Run("Read that waits", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		r := startRead(st, 16)
		waiting(t, "Read", r)
		closeSession(t, s)
		expectErr(t, "Read", r, ErrSessionClosed)
		expectErr(t, "a second Read", startRead(st, 16), ErrSessionClosed)
	})
	t.Run("Reads that wait on three streams", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		opened1 := openStream(t, s, p, 1)
		opened3 := openStream(t, s, p, 3)
		accepted := acceptStream(t, s, p, 2)

		reads := []<-chan result[int]{
			startRead(opened1, 16), startRead(opened1, 16),
			startRead(opened3, 16),
			startRead(accepted, 16),
		}
		waiting(t, "Read", reads...)
		closeSession(t, s)
		for _, r := range reads {
			expectErr(t, "Read", r, ErrSessionClosed)
		}
	})
	t.Run("Read after Close", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		closeSession(t, s)
		expectErr(t, "Read", startRead(st, 16), ErrSessionClosed)
	})
	// Close of the stream and an RST came first, so their errors stay.
	t.Run("stream with Close before", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		c := startClose(st)
		p.read()
		await(t, "Close of the stream", c)
		closeSession(t, s)
		expectErr(t, "Read", startRead(st, 16), ErrStreamClosed)
	})
	t.Run("stream with an RST before", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		p.write(rst(1))
		p.sync()
		closeSession(t, s)
		expectErr(t, "Read", startRead(st, 16), ErrStreamReset)
	})
	// The program calls Close on each stream when it has finished with it,
	// also after the session has ended. That Close must return, and Read
	// does not return the data after it.
	t.Run("Close of the stream after", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		p.writeData(1, []byte("hello"))
		p.sync()
		closeSession(t, s)
		select {
		case <-startClose(st):
		case <-time.After(wait):
			t.Fatalf("Close of the stream did not return within %v", wait)
		}
		expectErr(t, "Read", startRead(st, 16), ErrStreamClosed)
	})
	t.Run("Close of the stream after, without data", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		closeSession(t, s)
		select {
		case <-startClose(st):
		case <-time.After(wait):
			t.Fatalf("Close of the stream did not return within %v", wait)
		}
		expectErr(t, "Read", startRead(st, 16), ErrStreamClosed)
		expectWrite(t, "Write", startWrite(st, []byte("hello")), 0, ErrStreamClosed)
		expectErr(t, "CloseWrite", startCloseWrite(st), ErrStreamClosed)
	})
}

// TestSessionCloseReadData checks that the end of the session does not take
// away the data that arrived before it. Read returns that data first. Then it
// returns io.EOF if the peer had sent its FIN: the stream ended in the normal
// way, and the end of the session changes nothing for it. Without the FIN,
// Read returns ErrSessionClosed, so that the program knows that the data is
// not complete.
func TestSessionCloseReadData(t *testing.T) {
	t.Run("data that arrived before", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		p.writeData(1, []byte("hello"))
		p.sync()
		closeSession(t, s)
		expectData(t, st, []byte("hello"))
		expectErr(t, "Read after the data", startRead(st, 16), ErrSessionClosed)
	})
	t.Run("data and FIN that arrived before", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		p.writeData(1, []byte("hello"))
		p.write(fin(1))
		p.sync()
		closeSession(t, s)
		expectData(t, st, []byte("hello"))
		expectEOF(t, st)
		expectEOF(t, st)
	})
	t.Run("FIN that arrived before", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		p.write(fin(1))
		p.sync()
		closeSession(t, s)
		expectEOF(t, st)
	})
}

// TestSessionCloseWrite checks that Close of a session ends each Write that
// is in progress, and that Write and CloseWrite return ErrSessionClosed after
// it.
func TestSessionCloseWrite(t *testing.T) {
	t.Run("Write after Close", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		closeSession(t, s)
		// Two times: the first Write must not keep a lock of the stream.
		for range 2 {
			expectWrite(t, "Write", startWrite(st, []byte("hello")), 0, ErrSessionClosed)
		}
		expectErr(t, "Read after the Writes", startRead(st, 16), ErrSessionClosed)
		p.expectEnd()
	})
	t.Run("CloseWrite after Close", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		closeSession(t, s)
		// Two times: the first CloseWrite must not keep a lock of the stream.
		for range 2 {
			expectErr(t, "CloseWrite", startCloseWrite(st), ErrSessionClosed)
		}
		expectErr(t, "Read after the CloseWrites", startRead(st, 16), ErrSessionClosed)
		p.expectEnd()
	})
	// Close of the stream and an RST came first, so their errors stay.
	t.Run("stream with Close before", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		c := startClose(st)
		p.read()
		await(t, "Close of the stream", c)
		closeSession(t, s)
		expectWrite(t, "Write", startWrite(st, []byte("hello")), 0, ErrStreamClosed)
		expectErr(t, "CloseWrite", startCloseWrite(st), ErrStreamClosed)
	})
	t.Run("stream with an RST before", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		p.write(rst(1))
		p.sync()
		closeSession(t, s)
		expectWrite(t, "Write", startWrite(st, []byte("hello")), 0, ErrStreamReset)
		expectErr(t, "CloseWrite", startCloseWrite(st), ErrStreamReset)
	})
	t.Run("Write that waits for window", func(t *testing.T) {
		s, _, _, w := blockedSession(t)

		closeSession(t, s)
		expectWrite(t, "Write", w, window, ErrSessionClosed)
	})
	t.Run("CloseWrite behind a Write that waits for window", func(t *testing.T) {
		s, st, _, w := blockedSession(t)
		cw := startCloseWrite(st)
		waiting(t, "CloseWrite", cw)

		closeSession(t, s)
		expectWrite(t, "Write", w, window, ErrSessionClosed)
		expectErr(t, "CloseWrite", cw, ErrSessionClosed)
	})
	// The peer has read the header of the data frame and not the payload,
	// so the Write is in a Write to the connection.
	t.Run("Write that waits for the peer", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		w := startWrite(st, pattern(1, 1000))
		if got, want := p.read(), (header{Type: typeData, StreamID: 1, Length: 1000}); got != want {
			t.Fatalf("Write sent %+v, want %+v", got, want)
		}
		waiting(t, "Write", w)

		closeSession(t, s)
		expectFailed(t, "Write", w)
	})
	// The second Write waits for the first one, which waits for the peer.
	// When the session ends, the two return.
	t.Run("Write behind a Write that waits for the peer", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		first := startWrite(st, pattern(1, 1000))
		if got, want := p.read(), (header{Type: typeData, StreamID: 1, Length: 1000}); got != want {
			t.Fatalf("Write sent %+v, want %+v", got, want)
		}
		second := startWrite(st, pattern(2, 1000))
		waiting(t, "Write", first, second)

		closeSession(t, s)
		expectFailed(t, "the first Write", first)
		expectFailed(t, "the second Write", second)
		expectWrite(t, "a third Write", startWrite(st, []byte("hello")), 0, ErrSessionClosed)
	})
}

// TestSessionEnds checks that a session ends in the same way for each cause:
// Close, a connection that the peer closes, a connection that breaks, and a
// peer that breaks the protocol. All calls that wait return ErrSessionClosed,
// and the session closes its connection one time.
func TestSessionEnds(t *testing.T) {
	causes := []struct {
		name string
		end  func(s *Session, conn io.ReadWriteCloser, p *peer)
	}{
		{"Close", func(s *Session, _ io.ReadWriteCloser, _ *peer) { s.Close() }},
		{"the peer closes the connection", func(_ *Session, _ io.ReadWriteCloser, p *peer) { p.conn.Close() }},
		{"the peer breaks the protocol", func(_ *Session, _ io.ReadWriteCloser, p *peer) {
			p.writeBytes([]byte{1, 1, 0, 1, 0, 0, 0, 2, 0, 0, 0, 0}) // version 1
		}},
		{"the peer sends more than the window", func(_ *Session, _ io.ReadWriteCloser, p *peer) {
			p.write(header{Type: typeData, StreamID: 1, Length: fullWindow + 1})
		}},
	}
	for _, c := range causes {
		t.Run(c.name, func(t *testing.T) {
			conn, p := newPeer(t)
			s := Client(conn)
			idle := openStream(t, s, p, 1)
			busy := openStream(t, s, p, 3)

			r := startRead(idle, 16)
			w := startWrite(busy, pattern(1, window+3000))
			p.readData(3, window)
			accept := start(s.Accept)
			waiting(t, "Read or Write", r, w)
			waiting(t, "Accept", accept)

			c.end(s, conn, p)

			expectErr(t, "Read", r, ErrSessionClosed)
			expectWrite(t, "Write", w, window, ErrSessionClosed)
			expectErr(t, "Accept", accept, ErrSessionClosed)

			expectErr(t, "Open after the end", start(s.Open), ErrSessionClosed)
			expectErr(t, "Accept after the end", start(s.Accept), ErrSessionClosed)
			expectErr(t, "Read after the end", startRead(idle, 16), ErrSessionClosed)
			expectWrite(t, "Write after the end", startWrite(idle, []byte("hello")), 0, ErrSessionClosed)
			expectErr(t, "CloseWrite after the end", startCloseWrite(idle), ErrSessionClosed)

			p.expectClosed()
			expectOneClose(t, conn)
			closeSession(t, s)
			expectOneClose(t, conn)
		})
	}

	// A peer that has sent all its data and its FIN can close the connection
	// immediately. The stream ended in the normal way: Read returns all the
	// data and io.EOF, not an error.
	for _, size := range []int{5, 100 * 1024, fullWindow} {
		t.Run(fmt.Sprintf("%d bytes and FIN, then the peer closes the connection", size), func(t *testing.T) {
			conn, p := newPeer(t)
			s := Client(conn)
			st := openStream(t, s, p, 1)

			data := pattern(1, size)
			p.writeData(1, data)
			p.write(fin(1))
			// The session has read the FIN, but that does not show that it
			// has dealt with it. See TestSessionPair for the case where the
			// end comes first.
			p.sync()
			p.conn.Close()

			expectAll(t, st, data)
			expectEOF(t, st)
			expectOneClose(t, conn)
		})
	}
	t.Run("data without FIN, then the peer closes the connection", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		data := pattern(1, 100*1024)
		p.writeData(1, data)
		p.conn.Close()

		expectData(t, st, data)
		expectErr(t, "Read after the data", startRead(st, 16), ErrSessionClosed)
	})
}

// TestSessionCloseAfterCloseWrite checks Write and CloseWrite on a stream
// that had a CloseWrite before the session ended. CloseWrite ends one
// direction only, so the stream did not end before the session: the error is
// that of the session.
func TestSessionCloseAfterCloseWrite(t *testing.T) {
	t.Run("CloseWrite, then Close of the session", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		cw := startCloseWrite(st)
		p.expect(finStream1)
		await(t, "CloseWrite", cw)
		closeSession(t, s)

		expectWrite(t, "Write", startWrite(st, []byte("hello")), 0, ErrSessionClosed)
		expectErr(t, "a second CloseWrite", startCloseWrite(st), ErrSessionClosed)
	})
	// CloseWrite could not write the FIN, so the peer does not know that the
	// direction ended. A second CloseWrite must not return nil.
	t.Run("CloseWrite that cannot write the FIN", func(t *testing.T) {
		inner, p := newPeer(t)
		conn := &brokenConn{ReadWriteCloser: inner}
		s := Client(conn)
		st := openStream(t, s, p, 1)

		conn.broken.Store(true)
		expectFailed(t, "CloseWrite", startCloseWrite(st))

		expectErr(t, "a second CloseWrite", startCloseWrite(st), ErrSessionClosed)
		expectWrite(t, "Write", startWrite(st, []byte("hello")), 0, ErrSessionClosed)
	})
}

// TestSessionCloseNoWrite checks that a session that has ended does not
// write to its connection. The session has called Close on the connection,
// and an io.WriteCloser does not say what Write does after Close.
func TestSessionCloseNoWrite(t *testing.T) {
	expectNoWrite := func(t *testing.T, conn io.ReadWriteCloser) {
		t.Helper()
		if n := conn.(*exclusiveConn).lateWrites.Load(); n != 0 {
			t.Fatalf("the session called Write on the connection %d times after it called Close on the connection, want 0", n)
		}
	}
	// Close of a stream sends an RST. After the end of the session there is
	// no connection for it.
	t.Run("Close of a stream", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		closeSession(t, s)
		select {
		case <-start(func() (struct{}, error) { return struct{}{}, st.Close() }):
		case <-time.After(wait):
			t.Fatalf("Close of the stream did not return within %v", wait)
		}
		expectNoWrite(t, conn)
	})
	// A frame waits for its turn while another frame waits for the peer. The
	// session ends in that time. The frame that waited for its turn must not
	// go out when its turn comes.
	t.Run("frame that waits behind another frame", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		busy := openStream(t, s, p, 1)
		other := openStream(t, s, p, 3)

		first := startWrite(busy, pattern(1, 1000))
		if got, want := p.read(), (header{Type: typeData, StreamID: 1, Length: 1000}); got != want {
			t.Fatalf("Write sent %+v, want %+v", got, want)
		}
		second := startWrite(other, pattern(2, 1000))
		waiting(t, "Write", first, second)

		closeSession(t, s)
		expectFailed(t, "the first Write", first)
		expectFailed(t, "the second Write", second)
		expectNoWrite(t, conn)
	})
	// Read sends a window update when it has taken minUpdate.
	t.Run("Read that takes a full window", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		data := pattern(1, fullWindow)
		p.writeData(1, data)
		p.sync()
		closeSession(t, s)

		expectData(t, st, data)
		expectErr(t, "Read after the data", startRead(st, 16), ErrSessionClosed)
		expectNoWrite(t, conn)
	})
}

// TestSessionCloseNoWait checks that a call that has a frame to send after
// the end of the session does not wait for the connection. In each case a
// frame of another stream waits for the peer, and Close of the connection has
// not finished: on a WebSocket it can wait for a write deadline. The frame
// of the call cannot go out, so the call has nothing to wait for.
func TestSessionCloseNoWait(t *testing.T) {
	// setup returns a stream of a session that has ended. Another stream of
	// the session has a Write that waits for the peer, and Close of the
	// connection waits until the test finishes. prepare runs before all
	// that, while the connection works.
	setup := func(t *testing.T, prepare func(p *peer)) *Stream {
		t.Helper()
		inner, p := newPeer(t)
		conn := newSlowCloseConn(t, inner)
		s := Client(conn)
		busy := openStream(t, s, p, 1)
		idle := openStream(t, s, p, 3)
		prepare(p)

		w := startWrite(busy, pattern(1, 1000))
		if got, want := p.read(), (header{Type: typeData, StreamID: 1, Length: 1000}); got != want {
			t.Fatalf("Write sent %+v, want %+v", got, want)
		}
		waiting(t, "Write", w)

		go s.Close()
		select {
		case <-conn.entered:
		case <-time.After(wait):
			t.Fatalf("the session did not call Close on the connection within %v", wait)
		}
		return idle
	}

	t.Run("Close of a stream", func(t *testing.T) {
		st := setup(t, func(*peer) {})
		await(t, "Close of the stream", startClose(st))
	})
	// Read has a window update to send when it has taken minUpdate.
	t.Run("Read that takes a full window", func(t *testing.T) {
		data := pattern(3, fullWindow)
		st := setup(t, func(p *peer) {
			p.writeData(3, data)
			p.sync()
		})
		expectData(t, st, data)
		expectErr(t, "Read after the data", startRead(st, 16), ErrSessionClosed)
	})
}

// TestSessionCloseLateFrames checks that a stream keeps the error
// ErrSessionClosed. The session can read more frames after it has ended: a
// frame that was on its way, or frames that arrive while Close of the
// connection takes time. Such a frame must not make Read return data, io.EOF
// or a different error after Read returned ErrSessionClosed.
func TestSessionCloseLateFrames(t *testing.T) {
	data := header{Type: typeData, StreamID: 1, Length: 4}
	dataFIN := header{Type: typeData, Flags: flagFIN, StreamID: 1, Length: 4}
	late := []struct {
		name string
		// early arrives before Close. When it ends in a payload, the session
		// has found the stream and waits for the other bytes.
		early  []byte
		frames []byte
	}{
		{"data", nil, slices.Concat(encoded(data), []byte("late"))},
		{"FIN", nil, encoded(fin(1))},
		{"data and FIN", nil, slices.Concat(encoded(data), []byte("late"), encoded(fin(1)))},
		{"RST", nil, encoded(rst(1))},
		{"the end of a payload", slices.Concat(encoded(data), []byte("l")), []byte("ate")},
		{"the end of a payload with FIN", slices.Concat(encoded(dataFIN), []byte("l")), []byte("ate")},
	}
	for _, l := range late {
		t.Run(l.name, func(t *testing.T) {
			inner, p := newPeer(t)
			conn := newSlowCloseConn(t, inner)
			s := Client(conn)
			st := openStream(t, s, p, 1)
			p.writeBytes(l.early)

			closed := start(func() (struct{}, error) { return struct{}{}, s.Close() })
			select {
			case <-conn.entered:
			case <-time.After(wait):
				t.Fatalf("the session did not call Close on the connection within %v", wait)
			}
			expectErr(t, "Read", startRead(st, 16), ErrSessionClosed)

			// The connection is still open. A session that has stopped
			// reading is correct too, so the test does not wait for this
			// write.
			go p.conn.Write(l.frames)
			time.Sleep(quiet)
			for range 2 {
				expectErr(t, "Read after the late frames", startRead(st, 16), ErrSessionClosed)
			}

			conn.release()
			await(t, "Close of the session", closed)
		})
	}
}

// TestSessionCloseReleases checks that a session that has ended keeps no
// streams. Each Stream refers to its session, so a program that holds one
// Stream would also hold the data of all the others.
func TestSessionCloseReleases(t *testing.T) {
	expectNone := func(t *testing.T, s *Session) {
		t.Helper()
		if n, queued := streamCount(s), len(s.acceptQueue); n != 0 || queued != 0 {
			t.Fatalf("the session keeps %d streams and %d in the accept queue, want none", n, queued)
		}
	}

	t.Run("streams that wait for Accept", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		for _, id := range []uint32{2, 4, 6} {
			p.write(syn(id))
			p.writeData(id, []byte("hello"))
		}
		p.sync()

		closeSession(t, s)
		expectNone(t, s)
	})
	t.Run("SYN after Close", func(t *testing.T) {
		inner, p := newPeer(t)
		conn := newSlowCloseConn(t, inner)
		s := Client(conn)

		closed := start(func() (struct{}, error) { return struct{}{}, s.Close() })
		select {
		case <-conn.entered:
		case <-time.After(wait):
			t.Fatalf("the session did not call Close on the connection within %v", wait)
		}
		// The session does not have to read this, so do not wait for it.
		go p.conn.Write(encoded(syn(2)))
		time.Sleep(quiet)
		expectNone(t, s)

		conn.release()
		await(t, "Close of the session", closed)
	})
}

// encoded returns the bytes of h.
func encoded(h header) []byte {
	b := h.encode()
	return b[:]
}

// slowCloseConn is a connection whose Close takes time: Close closes entered
// when it starts, and continues only after the test calls release.
type slowCloseConn struct {
	io.ReadWriteCloser
	entered  chan struct{}
	released chan struct{}
	once     sync.Once
}

func newSlowCloseConn(t *testing.T, conn io.ReadWriteCloser) *slowCloseConn {
	c := &slowCloseConn{ReadWriteCloser: conn, entered: make(chan struct{}), released: make(chan struct{})}
	t.Cleanup(c.release)
	return c
}

func (c *slowCloseConn) Close() error {
	close(c.entered)
	<-c.released
	return c.ReadWriteCloser.Close()
}

// release lets Close continue.
func (c *slowCloseConn) release() {
	c.once.Do(func() { close(c.released) })
}

// brokenConn is a connection on which each Write fails after the test sets
// broken. Read and Close work as before.
type brokenConn struct {
	io.ReadWriteCloser
	broken atomic.Bool
}

var errBroken = errors.New("the test broke the connection")

func (c *brokenConn) Write(p []byte) (int, error) {
	if c.broken.Load() {
		return 0, errBroken
	}
	return c.ReadWriteCloser.Write(p)
}

// dataLimitConn returns err when it has written the given number of bytes
// of data frames, including their headers.
type dataLimitConn struct {
	io.ReadWriteCloser
	left int
	err  error
}

func (c *dataLimitConn) Write(p []byte) (int, error) {
	if p[1] != typeData {
		return c.ReadWriteCloser.Write(p)
	}
	n, err := c.ReadWriteCloser.Write(p[:min(len(p), c.left)])
	c.left -= n
	if err == nil && c.left == 0 {
		err = c.err
	}
	return n, err
}

// TestWriteCountOnError checks that Write counts only complete frames when the
// connection stops in the middle of one, and that a short write without an
// error also ends the session.
func TestWriteCountOnError(t *testing.T) {
	const firstFrame = headerSize + frameMax
	for _, c := range []struct {
		name    string
		size    int
		limit   int
		err     error
		want    int
		wantErr error
	}{
		{"short write without error", 5, headerSize - 1, nil, 0, io.ErrShortWrite},
		{"header only", 5, headerSize, errBroken, 0, errBroken},
		{"partial payload", 5, headerSize + 2, errBroken, 0, errBroken},
		{"partial second frame", frameMax + 5, firstFrame + headerSize + 2, errBroken, frameMax, errBroken},
	} {
		t.Run(c.name, func(t *testing.T) {
			inner, p := newPeer(t)
			conn := &dataLimitConn{ReadWriteCloser: inner, left: c.limit, err: c.err}
			st := openStream(t, Client(conn), p, 1)

			w := startWrite(st, pattern(1, c.size))
			p.readPayload(uint32(c.limit))
			expectWrite(t, "Write", w, c.want, c.wantErr)
			p.expectEnd()
		})
	}
}

// TestWriteFails checks that the session ends when a write to the connection
// fails, for each call that writes a frame. After a failed write, the bytes
// on the connection can stop in the middle of a frame, so the session cannot
// continue. The call returns an error, and the session ends as in
// TestSessionEnds.
func TestWriteFails(t *testing.T) {
	calls := []struct {
		name string
		// prepare runs while the connection works. It returns the call that
		// meets the failure.
		prepare func(t *testing.T, s *Session, p *peer) func() error
	}{
		{"Open", func(t *testing.T, s *Session, p *peer) func() error {
			return func() error { _, err := s.Open(); return err }
		}},
		{"Accept", func(t *testing.T, s *Session, p *peer) func() error {
			p.write(syn(2))
			p.sync()
			return func() error { _, err := s.Accept(); return err }
		}},
		{"Write", func(t *testing.T, s *Session, p *peer) func() error {
			st := openStream(t, s, p, 3)
			return func() error { _, err := st.Write([]byte("hello")); return err }
		}},
		{"CloseWrite", func(t *testing.T, s *Session, p *peer) func() error {
			return openStream(t, s, p, 3).CloseWrite
		}},
	}
	for _, c := range calls {
		t.Run(c.name, func(t *testing.T) {
			inner, p := newPeer(t)
			conn := &brokenConn{ReadWriteCloser: inner}
			s := Client(conn)
			idle := openStream(t, s, p, 1)
			r := startRead(idle, 16)
			call := c.prepare(t, s, p)
			waiting(t, "Read", r)

			conn.broken.Store(true)
			expectFailed(t, c.name, start(func() (struct{}, error) { return struct{}{}, call() }))

			expectErr(t, "Read on another stream", r, ErrSessionClosed)
			expectErr(t, "Open after the failure", start(s.Open), ErrSessionClosed)
			expectErr(t, "Accept after the failure", start(s.Accept), ErrSessionClosed)
			p.expectClosed()
			expectOneClose(t, inner)
		})
	}

	// Close of a stream does not wait for its RST, so it returns nil. The
	// session must still end when the write fails.
	t.Run("Close of a stream", func(t *testing.T) {
		inner, p := newPeer(t)
		conn := &brokenConn{ReadWriteCloser: inner}
		s := Client(conn)
		st, idle := openStream(t, s, p, 1), openStream(t, s, p, 3)
		r := startRead(idle, 16)
		waiting(t, "Read", r)

		conn.broken.Store(true)
		await(t, "Close", startClose(st))

		expectErr(t, "Read on another stream", r, ErrSessionClosed)
		expectErr(t, "Open after the failure", start(s.Open), ErrSessionClosed)
		p.expectClosed()
		expectOneClose(t, inner)
	})

	// Read writes a window update when it has taken minUpdate. The write
	// fails, and the session ends. Read must still return all the data that
	// arrived: it returns the data with a nil error, and reports the end of
	// the session only when no data is left.
	t.Run("window update of Read", func(t *testing.T) {
		inner, p := newPeer(t)
		conn := &brokenConn{ReadWriteCloser: inner}
		s := Client(conn)
		st := openStream(t, s, p, 1)
		idle := openStream(t, s, p, 3)
		r := startRead(idle, 16)

		data := pattern(1, fullWindow)
		p.writeData(1, data)
		p.sync()
		conn.broken.Store(true)

		buf := make([]byte, 4096)
		var got []byte
		for len(got) < len(data) {
			read := start(func() (int, error) { return st.Read(buf) })
			select {
			case res := <-read:
				if res.err != nil || res.v <= 0 {
					t.Fatalf("Read returned (%d, %v) after %d of %d bytes, want data and a nil error", res.v, res.err, len(got), len(data))
				}
				got = append(got, buf[:res.v]...)
			case <-time.After(wait):
				t.Fatalf("Read did not return within %v after %d of %d bytes", wait, len(got), len(data))
			}
		}
		if !bytes.Equal(got, data) {
			t.Fatalf("Read returned %d bytes that are not the bytes that the peer wrote", len(got))
		}
		expectErr(t, "Read after the data", startRead(st, 16), ErrSessionClosed)
		expectErr(t, "Read on another stream", r, ErrSessionClosed)
		p.expectClosed()
		expectOneClose(t, inner)
	})
	// The same when the connection is gone before Read sends the update.
	t.Run("a full window without FIN, then the peer closes the connection", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		data := pattern(1, fullWindow)
		p.writeData(1, data)
		p.conn.Close()

		expectData(t, st, data)
		expectErr(t, "Read after the data", startRead(st, 16), ErrSessionClosed)
		expectOneClose(t, conn)
	})
}

// TestSessionCloseConcurrent runs Close of a session while other goroutines
// use the session and its streams. The race detector looks at the fields that
// they share. A call that does not return shows a goroutine that the end of
// the session did not wake, or two goroutines that wait for the locks of each
// other.
func TestSessionCloseConcurrent(t *testing.T) {
	// drained returns a session whose peer reads and drops all frames.
	drained := func(t *testing.T) *Session {
		conn, p := newPeer(t)
		go io.Copy(io.Discard, p.conn)
		return Client(conn)
	}

	t.Run("Open and Read", func(t *testing.T) {
		for range 30 {
			s := drained(t)
			var calls []<-chan result[struct{}]
			for range 8 {
				calls = append(calls, start(func() (struct{}, error) {
					st, err := s.Open()
					if err != nil {
						return struct{}{}, nil
					}
					if _, err := st.Read(make([]byte, 16)); !errors.Is(err, ErrSessionClosed) {
						return struct{}{}, fmt.Errorf("Read returned %v, want %v", err, ErrSessionClosed)
					}
					return struct{}{}, nil
				}))
			}
			closeSession(t, s)
			for _, c := range calls {
				await(t, "Open and Read", c)
			}
		}
	})
	t.Run("Close of the streams", func(t *testing.T) {
		for range 30 {
			s := drained(t)
			var streams []*Stream
			for range 8 {
				streams = append(streams, awaitStream(t, "Open", start(s.Open)))
			}
			var calls []<-chan result[struct{}]
			for _, st := range streams {
				calls = append(calls, startClose(st))
			}
			closeSession(t, s)
			for _, c := range calls {
				select {
				case <-c:
				case <-time.After(wait):
					t.Fatalf("Close of a stream did not return within %v", wait)
				}
			}
		}
	})
	t.Run("Write and CloseWrite", func(t *testing.T) {
		for range 30 {
			s := drained(t)
			var calls []<-chan result[struct{}]
			for range 8 {
				st := awaitStream(t, "Open", start(s.Open))
				calls = append(calls, start(func() (struct{}, error) {
					for {
						if _, err := st.Write(make([]byte, 100)); err != nil {
							return struct{}{}, st.CloseWrite()
						}
					}
				}))
			}
			closeSession(t, s)
			for _, c := range calls {
				select {
				case <-c:
				case <-time.After(wait):
					t.Fatalf("Write and CloseWrite did not return within %v", wait)
				}
			}
		}
	})
}

// TestSessionPair connects two sessions and ends one of them. The other
// session sees the end of the connection and ends too.
func TestSessionPair(t *testing.T) {
	ends := []struct {
		name string
		end  func(t *testing.T, client *Session, a io.ReadWriteCloser)
	}{
		{"Close of the client session", func(t *testing.T, client *Session, _ io.ReadWriteCloser) { closeSession(t, client) }},
		{"the connection breaks", func(_ *testing.T, _ *Session, a io.ReadWriteCloser) { breakConn(a) }},
	}
	for _, e := range ends {
		t.Run(e.name, func(t *testing.T) {
			a, b := newConnPair(t)
			client, server := Client(a), Server(b)
			x, y := streamPair(t, client, server)

			reads := []<-chan result[int]{startRead(x, 16), startRead(y, 16)}
			accepts := []<-chan result[*Stream]{start(client.Accept), start(server.Accept)}
			waiting(t, "Read", reads...)
			waiting(t, "Accept", accepts...)

			e.end(t, client, a)

			for _, r := range reads {
				expectErr(t, "Read", r, ErrSessionClosed)
			}
			for _, accept := range accepts {
				expectErr(t, "Accept", accept, ErrSessionClosed)
			}
			expectErr(t, "Open on the client", start(client.Open), ErrSessionClosed)
			expectErr(t, "Open on the server", start(server.Open), ErrSessionClosed)
			expectOneClose(t, a)
			expectOneClose(t, b)
		})
	}

	// The client sends all its data and its FIN, and then ends the session.
	// The server reads the stream after that and gets all of it.
	t.Run("transfer that finished before Close", func(t *testing.T) {
		a, b := newConnPair(t)
		client, server := Client(a), Server(b)
		x, y := streamPair(t, client, server)
		other, _ := streamPair(t, client, server)

		data := pattern(1, 200*1024)
		writeAll(t, x, data)
		closeWrite(t, x)
		// The server has read the FIN, but that does not show that it has
		// dealt with it. It reads this frame only after that. Without it,
		// Read on the server can send a window update before the server
		// knows the FIN: the write fails, the server session ends, and the
		// stream has no FIN at that moment.
		writeAll(t, other, []byte("sync"))
		closeSession(t, client)

		expectAll(t, y, data)
		// The data and the FIN arrive before the server sees the end of the
		// connection. Accept returns when the server session has ended, and
		// only then is the error of Write specified.
		expectErr(t, "Accept on the server", start(server.Accept), ErrSessionClosed)
		expectErr(t, "Write on the server", startWrite(y, []byte("reply")), ErrSessionClosed)
	})
}

// TestRelaySessionEnds runs a TCP tunnel with a session in the middle:
//
//	app <-TCP-> relay <-stream-> [client session ... server session] <-stream-> relay <-TCP-> target
//
// The target sends data without end. Then the connection between the two
// sessions ends. The two relays must return and close the connections of the
// app and of the target: without that, each of them holds a connection to a
// tunnel that is gone.
func TestRelaySessionEnds(t *testing.T) {
	ends := []struct {
		name string
		end  func(t *testing.T, client *Session, a io.ReadWriteCloser)
	}{
		{"Close of the client session", func(t *testing.T, client *Session, _ io.ReadWriteCloser) { closeSession(t, client) }},
		{"the connection breaks", func(_ *testing.T, _ *Session, a io.ReadWriteCloser) { breakConn(a) }},
	}
	for _, e := range ends {
		t.Run(e.name, func(t *testing.T) {
			a, b := newConnPair(t)
			client, server := Client(a), Server(b)
			x, y := streamPair(t, client, server)

			app, appSide := tcpPair(t)
			targetSide, target := tcpPair(t)

			run := func(p, q io.ReadWriteCloser) <-chan result[struct{}] {
				return start(func() (struct{}, error) { return struct{}{}, relay(p, q) })
			}
			near := run(appSide, x)
			far := run(y, targetSide)

			chunk := bytes.Repeat([]byte{'x'}, 32*1024)
			sent := start(func() (int, error) {
				total := 0
				for {
					n, err := target.Write(chunk)
					total += n
					if err != nil {
						return total, err
					}
				}
			})

			app.SetDeadline(time.Now().Add(wait))
			if _, err := io.ReadFull(app, make([]byte, 100*1024)); err != nil {
				t.Fatalf("the app reads the first part: %v", err)
			}

			e.end(t, client, a)

			select {
			case r := <-sent:
				if r.err == nil {
					t.Fatalf("the target stopped without an error after %d bytes", r.v)
				}
			case <-time.After(wait):
				t.Fatalf("the target can still send %v after the tunnel ended", wait)
			}
			// The app reads what is left and then sees its connection end.
			app.SetDeadline(time.Now().Add(wait))
			if _, err := io.Copy(io.Discard, app); errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("the connection of the app is still open %v after the tunnel ended", wait)
			}
			for name, r := range map[string]<-chan result[struct{}]{"app": near, "target": far} {
				select {
				case <-r:
				case <-time.After(wait):
					t.Fatalf("relay on the side of the %s did not return within %v", name, wait)
				}
			}
		})
	}
}

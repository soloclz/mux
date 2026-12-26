package mux

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"
	"testing/synctest"
	"time"
)

// A session sends a ping at each keepAliveInterval. If nothing arrives in two
// of these intervals, one after the other, the peer does not answer any more,
// and the session ends.
//
// These tests run in a bubble of package synctest, which has a clock of its
// own: when all goroutines of the test wait, the clock moves to the time at
// which the next one continues. Thus a test of some minutes needs no time.

// bubble runs f as a subtest with a clock of its own.
func bubble(t *testing.T, name string, f func(t *testing.T)) {
	t.Helper()
	t.Run(name, func(t *testing.T) { synctest.Test(t, f) })
}

// nextPing checks that the session is quiet until keepAliveInterval after
// last, and that it sends a ping then. It returns the ping and its time. The
// value in Length is the choice of the session.
func (p *peer) nextPing(last time.Time) (header, time.Time) {
	p.t.Helper()
	time.Sleep(time.Until(last.Add(keepAliveInterval - time.Second)))
	p.expectQuiet("one second before the next ping")
	var b [headerSize]byte
	p.conn.SetReadDeadline(time.Now().Add(wait))
	if _, err := io.ReadFull(p.conn, b[:]); err != nil {
		p.t.Fatalf("no ping %v after the start or the last ping: %v", keepAliveInterval, err)
	}
	h := ping(binary.BigEndian.Uint32(b[8:]))
	if b != h.encode() {
		p.t.Fatalf("the session sent % x, want a ping: % x", b, h.encode())
	}
	now := time.Now()
	if got := now.Sub(last); got != keepAliveInterval {
		p.t.Fatalf("the session sent a ping after %v, want %v", got, keepAliveInterval)
	}
	return h, now
}

// TestKeepAlive checks the pings of a session that is not in use. The peer
// answers each of them.
func TestKeepAlive(t *testing.T) {
	for _, r := range roles {
		bubble(t, r.name, func(t *testing.T) {
			conn, p := newPeer(t)
			r.new(conn)

			last := time.Now()
			for range 10 {
				var h header
				h, last = p.nextPing(last)
				p.write(pingReply(h.Length))
			}
		})
	}
	bubble(t, "after the end of the session", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		h, _ := p.nextPing(time.Now())
		p.write(pingReply(h.Length))
		closeSession(t, s)
		time.Sleep(3 * keepAliveInterval)
		if n := conn.(*exclusiveConn).lateWrites.Load(); n != 0 {
			t.Fatalf("the session wrote %d frames after its end", n)
		}
	})
}

// TestRTT checks that the session measures the round trip with a ping at its
// start, and that only the first reply counts.
func TestRTT(t *testing.T) {
	for _, r := range roles {
		bubble(t, r.name, func(t *testing.T) {
			conn, p := newPeer(t)
			conn.(*exclusiveConn).dropPing = false
			s := r.new(conn)
			expectRTT := func(when string, want time.Duration) {
				t.Helper()
				p.sync()
				if got := time.Duration(s.rtt.Load()); got != want {
					t.Fatalf("%s: the round trip is %v, want %v", when, got, want)
				}
			}

			h := p.read()
			if h != ping(h.Length) {
				t.Fatalf("the session sent %+v first, want a ping", h)
			}
			time.Sleep(50 * time.Millisecond)
			p.write(ping(7))
			p.expectFrame(pingReply(7))
			p.write(header{Type: typePing})
			expectRTT("after pings that are not a reply", 0)

			time.Sleep(50 * time.Millisecond)
			p.write(pingReply(h.Length))
			expectRTT("after the first reply", 100*time.Millisecond)

			time.Sleep(time.Second)
			p.write(pingReply(h.Length))
			expectRTT("after the second reply", 100*time.Millisecond)
		})
	}
}

// expectAlive fails the test if the session has ended.
func expectAlive(t *testing.T, s *Session) {
	t.Helper()
	select {
	case <-s.closedEvent:
		t.Fatal("the session has ended, but the peer still answers")
	default:
	}
}

// TestKeepAliveNoAnswer checks a peer that does not answer any more, on a
// connection that stays open. The session sends a second ping after the first
// one without an answer, and ends when that one gets no answer too.
func TestKeepAliveNoAnswer(t *testing.T) {
	for _, r := range roles {
		bubble(t, r.name, func(t *testing.T) {
			conn, p := newPeer(t)
			s := r.new(conn)
			st := acceptStream(t, s, p, r.peerID)
			read := startRead(st, 1)
			accept := start(s.Accept)

			_, last := p.nextPing(time.Now())
			_, last = p.nextPing(last)
			time.Sleep(keepAliveInterval - time.Second)
			p.expectQuiet("one second before the end")
			p.expectEnd()
			if got := time.Since(last); got != keepAliveInterval {
				t.Fatalf("the session ended %v after the second ping, want %v", got, keepAliveInterval)
			}
			expectErr(t, "Read", read, ErrSessionClosed)
			expectErr(t, "Accept", accept, ErrSessionClosed)
			expectErr(t, "Open", start(s.Open), ErrSessionClosed)
		})
	}
	bubble(t, "after some answers", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		last := time.Now()
		for range 5 {
			var h header
			h, last = p.nextPing(last)
			p.write(pingReply(h.Length))
		}
		_, last = p.nextPing(last)
		p.nextPing(last)
		time.Sleep(keepAliveInterval - time.Second)
		expectAlive(t, s)
		p.expectEnd()
	})
	// Two intervals without an answer end the session only if there is no
	// answer between them.
	bubble(t, "each second ping has an answer", func(t *testing.T) {
		conn, p := newPeer(t)
		Client(conn)
		last := time.Now()
		for range 10 {
			var h header
			_, last = p.nextPing(last)
			h, last = p.nextPing(last)
			p.write(pingReply(h.Length))
		}
	})
	// This time is a promise to the program, so it does not depend on the
	// constant of the session.
	bubble(t, "30 seconds at most", func(t *testing.T) {
		conn, _ := newPeer(t)
		s := Client(conn)
		time.Sleep(30*time.Second + time.Millisecond)
		select {
		case <-s.closedEvent:
		default:
			t.Fatal("the session is still open 30s after the last sign of the peer")
		}
	})
	// The write of the ping cannot finish. That is the usual case after a
	// network stops: the buffers of the connection are full.
	bubble(t, "the peer reads nothing", func(t *testing.T) {
		conn, _ := newPeer(t)
		s := Client(conn)
		accept := start(s.Accept)

		time.Sleep(3*keepAliveInterval - time.Second)
		expectAlive(t, s)
		expectErr(t, "Accept", accept, ErrSessionClosed)
	})
	// Each frame of the peer shows that it is there, but the pings wait behind
	// the first one, which cannot finish. The session ends when too many wait.
	bubble(t, "the peer sends and reads nothing", func(t *testing.T) {
		conn, p := newPeer(t)
		Client(conn)
		b := update(99, 1).encode()

		// The frames arrive in the middle between two pings.
		time.Sleep(keepAliveInterval / 2)
		sent := 0
		for ; sent < maxPending; sent++ {
			p.conn.SetWriteDeadline(time.Now().Add(wait))
			if _, err := p.conn.Write(b[:]); err != nil {
				break
			}
			time.Sleep(keepAliveInterval)
		}
		if sent < minPending || sent == maxPending {
			t.Fatalf("the session was open for %d pings that the peer did not read, want %d at least and less than %d", sent, minPending, maxPending)
		}
	})
}

// TestKeepAliveAnyFrame checks a peer that does not answer the pings, but
// sends other frames. On a slow connection the answer can wait behind a lot of
// data, so each frame shows that the peer is there.
func TestKeepAliveAnyFrame(t *testing.T) {
	frames := []struct {
		name string
		send func(p *peer, i uint32) // i is 0, 1, 2 for the three frames
	}{
		{"data", func(p *peer, _ uint32) { p.writeData(1, []byte("x")) }},
		{"window update", func(p *peer, _ uint32) { p.write(update(1, 1)) }},
		{"window update for a stream that is not known", func(p *peer, _ uint32) { p.write(update(99, 1)) }},
		{"new stream", func(p *peer, i uint32) { p.write(syn(2 + 2*i)) }},
		{"reply to a different ping", func(p *peer, _ uint32) { p.write(pingReply(12345)) }},
		{"ping", func(p *peer, _ uint32) { p.write(ping(7)); p.expectFrame(pingReply(7)) }},
	}
	for _, f := range frames {
		bubble(t, f.name, func(t *testing.T) {
			conn, p := newPeer(t)
			s := Client(conn)
			openStream(t, s, p, 1)

			last := time.Now()
			for i := range uint32(3) {
				_, last = p.nextPing(last)
				time.Sleep(keepAliveInterval / 2)
				f.send(p, i)
			}
			_, last = p.nextPing(last)

			// That frame came before the last ping, so it is no answer to it.
			_, last = p.nextPing(last)
			time.Sleep(keepAliveInterval - time.Second)
			expectAlive(t, s)
			p.expectEnd()
			if got := time.Since(last); got != keepAliveInterval {
				t.Fatalf("the session ended %v after the last ping, want %v", got, keepAliveInterval)
			}
		})
	}
	bubble(t, "data all the time", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)
		p.conn.SetReadDeadline(time.Time{})
		pings := 0
		go func() {
			var b [headerSize]byte
			for {
				if _, err := io.ReadFull(p.conn, b[:]); err != nil {
					return
				}
				if b == ping(binary.BigEndian.Uint32(b[8:])).encode() {
					pings++
				}
			}
		}()

		const n = 100
		for range n {
			p.writeData(1, []byte("x"))
			time.Sleep(keepAliveInterval / 4)
		}
		expectAlive(t, s)
		expectData(t, st, bytes.Repeat([]byte("x"), n))
		synctest.Wait()
		if want := n/4 - 1; pings < want {
			t.Fatalf("the session sent %d pings, want %d at least", pings, want)
		}
	})
	// On a slow connection that carries a lot of data to the peer, the pings
	// arrive late there, and so do the answers. Only the pings of the peer
	// come in time. It sends one in each interval too, but its clock can be a
	// little early or late, so an interval of this end can be without one.
	bubble(t, "pings of the peer, a little early and late", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		p.conn.SetReadDeadline(time.Time{})
		go io.Copy(io.Discard, p.conn)

		begin := time.Now()
		for i := range 20 {
			at := begin.Add(time.Duration(i+1) * keepAliveInterval)
			if i%2 == 0 {
				at = at.Add(-time.Second)
			} else {
				at = at.Add(time.Second)
			}
			time.Sleep(time.Until(at))
			expectAlive(t, s)
			p.write(ping(uint32(i)))
		}
	})
	// The payload of one frame can take longer than keepAliveInterval. No other
	// frame can arrive in that time, also not the reply to a ping, but the
	// bytes show that the peer is there.
	bubble(t, "one frame that arrives slowly", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)
		p.conn.SetReadDeadline(time.Time{})
		go io.Copy(io.Discard, p.conn)

		payload := []byte("0123456789")
		p.write(header{Type: typeData, StreamID: 1, Length: uint32(len(payload))})
		for i := range payload {
			time.Sleep(keepAliveInterval * 3 / 4)
			expectAlive(t, s)
			p.writeBytes(payload[i : i+1])
		}
		expectData(t, st, payload)

		// The peer stops in the middle of a frame.
		p.write(header{Type: typeData, StreamID: 1, Length: 10})
		p.writeBytes([]byte("x"))
		read := startRead(st, 1)
		time.Sleep(3*keepAliveInterval + time.Second)
		expectErr(t, "Read", read, ErrSessionClosed)
	})
	// The session does not know stream 1, so it reads the payload and drops
	// it. The bytes show the same.
	bubble(t, "one frame that arrives slowly, for a stream that is not known", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Server(conn)
		go io.Copy(io.Discard, p.conn)

		p.write(header{Type: typeData, StreamID: 1, Length: 10})
		for range 10 {
			time.Sleep(keepAliveInterval * 3 / 4)
			expectAlive(t, s)
			p.writeBytes([]byte("x"))
		}
		p.write(syn(1))
		st := awaitStream(t, "Accept", start(s.Accept))
		p.writeData(1, []byte("hello"))
		expectData(t, st, []byte("hello"))
	})
}

// TestKeepAlivePair checks two sessions that nobody uses for one hour.
func TestKeepAlivePair(t *testing.T) {
	bubble(t, "one hour", func(t *testing.T) {
		a, b := newConnPair(t)
		client, server := Client(a), Server(b)
		time.Sleep(time.Hour)
		opened, accepted := streamPair(t, client, server)
		writeAll(t, opened, []byte("hello"))
		expectData(t, accepted, []byte("hello"))
	})
}

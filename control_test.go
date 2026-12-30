package mux

import (
	"errors"
	"os"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// The session sends two kinds of frame as an answer to a frame of the peer:
// the reply to a ping, and the RST for a stream that it cannot accept. The
// goroutine that reads the connection must not write them itself, because a
// write can wait until the peer reads. The frames wait in the session until
// they can go out.

// minPending is the number of such frames that must be able to wait in a
// session at the same time. maxPending is a number that a session must not
// reach: a peer that sends frames and reads nothing must not make the session
// hold more and more of them. The session ends before that.
const (
	minPending = 32
	maxPending = 4096
)

// ping returns a ping request with the value v. The reply carries the same
// value.
func ping(v uint32) header {
	return header{Type: typePing, Flags: flagSYN, Length: v}
}

// pingReply returns the reply to ping(v).
func pingReply(v uint32) header {
	return header{Type: typePing, Flags: flagACK, Length: v}
}

// expectFrame fails the test if the next frame from the session is not want.
func (p *peer) expectFrame(want header) {
	p.t.Helper()
	if got := p.read(); got != want {
		p.t.Fatalf("the session sent %+v, want %+v", got, want)
	}
}

// flood writes frame(0), frame(1), ... to the session and reads nothing. It
// returns the number of frames that the session read before it closed the
// connection. It fails the test if the session waits longer than
// enqueueTimeout for the peer, or reads limit frames. Call it in a bubble.
func flood(t *testing.T, p *peer, limit int, frame func(i int) header) int {
	t.Helper()
	time.Sleep(time.Second) // Do not end at the same time as a tick of keepAlive.
	for i := range limit {
		b := frame(i).encode()
		began := time.Now()
		p.conn.SetWriteDeadline(began.Add(enqueueTimeout + wait))
		if _, err := p.conn.Write(b[:]); err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("the session did not read frame number %d and did not end within %v", i+1, enqueueTimeout+wait)
			}
			if got := time.Since(began); got != enqueueTimeout {
				t.Fatalf("the session ended after a wait of %v, want %v", got, enqueueTimeout)
			}
			return i
		}
	}
	t.Fatalf("the session read %d frames from a peer that reads nothing, and did not end", limit)
	return 0
}

// fillAcceptQueue makes the peer open as many streams as the session holds
// for Accept. It returns the ID for the next stream of the peer.
func fillAcceptQueue(p *peer) uint32 {
	p.t.Helper()
	for i := range uint32(acceptBacklog) {
		p.write(syn(2 + 2*i))
	}
	return 2 + 2*acceptBacklog
}

// TestPing checks the reply to a ping: a ping frame with ACK, stream ID 0 and
// the value of the request.
func TestPing(t *testing.T) {
	for _, role := range roles {
		t.Run(role.name, func(t *testing.T) {
			conn, p := newPeer(t)
			role.new(conn)

			// The bytes are those of a ping of hashicorp/yamux and its reply.
			p.writeBytes([]byte{0, 2, 0, 1, 0, 0, 0, 0, 0x12, 0x34, 0x56, 0x78})
			p.expect([headerSize]byte{0, 2, 0, 2, 0, 0, 0, 0, 0x12, 0x34, 0x56, 0x78})
		})
	}
	t.Run("three pings", func(t *testing.T) {
		conn, p := newPeer(t)
		Client(conn)

		for _, v := range []uint32{0, 7, 0xffffffff} {
			p.write(ping(v))
			p.expectFrame(pingReply(v))
		}
	})
	// The session still does its other work.
	t.Run("ping, then a stream", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		p.write(ping(1))
		p.expectFrame(pingReply(1))
		st := acceptStream(t, s, p, 2)
		p.writeData(2, []byte("hello"))
		expectData(t, st, []byte("hello"))
	})
}

// TestPingNoWait checks that the session continues to read while a reply
// cannot go out, that replies wait in order, and that the number of replies
// that wait has a limit.
func TestPingNoWait(t *testing.T) {
	// The peer does not read the reply. The session must still read the
	// data frame that follows.
	t.Run("data arrives while a reply waits", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		p.write(ping(1))
		p.writeData(1, []byte("hello"))
		expectData(t, st, []byte("hello"))
		p.expectFrame(pingReply(1))
	})
	t.Run("replies wait in order", func(t *testing.T) {
		conn, p := newPeer(t)
		Client(conn)

		for v := range uint32(minPending) {
			p.write(ping(v))
		}
		for v := range uint32(minPending) {
			p.expectFrame(pingReply(v))
		}
	})
	// A frame of a caller and the replies use the connection one at a time.
	t.Run("Open while replies wait", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		for v := range uint32(4) {
			p.write(ping(v))
		}
		open := start(s.Open)
		// The SYN is somewhere between the replies. The replies keep their
		// order.
		next, sawSYN := uint32(0), false
		for range 5 {
			switch got := p.read(); {
			case got == sentSYN(1) && !sawSYN:
				sawSYN = true
			case got == pingReply(next):
				next++
			default:
				t.Fatalf("the session sent %+v, want the SYN of stream 1 or the reply to ping %d", got, next)
			}
		}
		awaitStream(t, "Open", open)
	})
	// A peer that sends pings and reads nothing must not make the session
	// keep more and more replies. The session waits, then ends.
	bubble(t, "pings from a peer that reads nothing", func(t *testing.T) {
		conn, p := newPeer(t)
		Client(conn)

		n := flood(t, p, maxPending, func(i int) header { return ping(uint32(i)) })
		if n < minPending {
			t.Fatalf("the session ended after %d pings, want %d or more", n, minPending)
		}
		expectOneClose(t, conn)
	})
	// The replies that wait do not go out after the end of the session. A
	// session that takes a reply or stops, at random, sends one in half of
	// the rounds, so there is more than one round.
	t.Run("Close of the session while replies wait", func(t *testing.T) {
		const rounds = 12
		var conns []*exclusiveConn
		for range rounds {
			conn, p := newPeer(t)
			s := Client(conn)

			for v := range uint32(5) {
				p.write(ping(v))
			}
			// The first byte of the first reply shows that its Write has
			// started, so that Write does not count as a late one. The
			// other replies wait behind it.
			p.conn.SetReadDeadline(time.Now().Add(wait))
			if _, err := p.conn.Read(make([]byte, 1)); err != nil {
				t.Fatalf("read the first byte of a reply: %v", err)
			}
			closeSession(t, s)
			conns = append(conns, conn.(*exclusiveConn))
		}
		time.Sleep(quiet)
		for _, conn := range conns {
			if n := conn.lateWrites.Load(); n != 0 {
				t.Fatalf("the session called Write on the connection %d times after it called Close on the connection, want 0", n)
			}
		}
	})
}

// TestPingFrames checks ping frames that are not a plain request. The
// session replies when the frame has SYN, and only then. It looks at nothing
// else in the frame. A ping has no payload, whatever its Length is.
func TestPingFrames(t *testing.T) {
	frames := []struct {
		name  string
		frame header
		reply bool
	}{
		// The session sends no ping, so it waits for no reply.
		{"reply that the session did not ask for", header{Type: typePing, Flags: flagACK, Length: 5}, false},
		{"no flags", header{Type: typePing, Length: 5}, false},
		{"SYN and ACK", header{Type: typePing, Flags: flagSYN | flagACK, Length: 5}, true},
		{"SYN and FIN", header{Type: typePing, Flags: flagSYN | flagFIN, Length: 5}, true},
		{"SYN and RST", header{Type: typePing, Flags: flagSYN | flagRST, Length: 5}, true},
		// The spec says that a ping has stream ID 0. The session does not
		// look at the ID, and its reply has ID 0.
		{"stream ID that is not 0", header{Type: typePing, Flags: flagSYN, StreamID: 3, Length: 5}, true},
		{"FIN only", header{Type: typePing, Flags: flagFIN, Length: 5}, false},
		// SYN asks for a reply on a ping only.
		{"go away with SYN", header{Type: typeGoAway, Flags: flagSYN}, false},
	}
	for _, f := range frames {
		t.Run(f.name, func(t *testing.T) {
			conn, p := newPeer(t)
			Client(conn)

			p.write(f.frame)
			if f.reply {
				p.expectFrame(pingReply(5))
			}
			// The reply to this ping is the next frame: the session sent
			// nothing more for the frame above, and is at a frame boundary.
			p.write(ping(9))
			p.expectFrame(pingReply(9))
		})
	}
}

// TestAcceptBacklog checks what the session does with a stream that the peer
// opens while acceptBacklog streams wait for Accept. The session sends an RST
// for the stream and keeps nothing of it.
func TestAcceptBacklog(t *testing.T) {
	t.Run("one stream too many", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		id := fillAcceptQueue(p)
		p.write(syn(id))
		p.expectFrame(rst(id))

		// The session continues, and Accept returns the streams that were
		// in the queue.
		accept := start(s.Accept)
		p.expectFrame(sentACK(2))
		awaitStream(t, "Accept", accept)
	})
	// The session must not wait until Accept makes room.
	t.Run("data arrives while the queue is full", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		id := fillAcceptQueue(p)
		p.write(syn(id))
		p.write(syn(id + 2))
		p.writeData(1, []byte("hello"))
		expectData(t, st, []byte("hello"))
		p.expectFrame(rst(id))
		p.expectFrame(rst(id + 2))
	})
	// The session did not keep the stream. When the queue has room again,
	// the peer can open a stream with the same ID. If the session had kept
	// it, the second SYN would be a stream that the peer opens two times,
	// and the session would close the connection.
	t.Run("the same ID again when the queue has room", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		id := fillAcceptQueue(p)
		p.write(syn(id))
		p.expectFrame(rst(id))

		accept := start(s.Accept)
		p.expectFrame(sentACK(2))
		awaitStream(t, "Accept", accept)

		p.write(syn(id))
		p.sync()
		var last *Stream
		for i := range uint32(acceptBacklog) {
			accept := start(s.Accept)
			want := sentACK(4 + 2*i)
			if got := p.read(); got != want {
				t.Fatalf("Accept sent %+v, want %+v", got, want)
			}
			last = awaitStream(t, "Accept", accept)
		}
		p.writeData(id, []byte("hello"))
		expectData(t, last, []byte("hello"))
	})
	// The session changes its table of streams only with the lock, for a
	// stream that it queues and for one that it refuses. Another goroutine
	// uses the table all the time, so the race detector sees a change
	// without the lock. The table is not visible on the connection, so this
	// subtest reads the fields of the session.
	t.Run("lock of the table of streams", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		stop, stopped := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(stopped)
			for {
				select {
				case <-stop:
					return
				default:
				}
				s.streamsLock.Lock()
				_ = s.streams[2]
				s.streamsLock.Unlock()
				runtime.Gosched()
			}
		}()
		defer func() {
			close(stop)
			<-stopped
		}()

		id := fillAcceptQueue(p)
		for range minPending {
			p.write(syn(id))
			p.expectFrame(rst(id))
			id += 2
		}
	})
	// Open uses the table of streams while the session refuses streams of
	// the peer. This subtest is for the race detector.
	t.Run("Open while the session refuses streams", func(t *testing.T) {
		// In each round the peer opens fewer streams than the number of
		// RSTs that can wait, and reads all the RSTs before the next round.
		const rounds, n = 10, minPending / 2
		conn, p := newPeer(t)
		s := Client(conn)

		id := fillAcceptQueue(p)
		for range rounds {
			opened := start(func() (int, error) {
				for i := range n {
					if _, err := s.Open(); err != nil {
						return i, err
					}
				}
				return n, nil
			})
			first := id
			wrote := start(func() (int, error) {
				for i := range uint32(n) {
					b := syn(first + 2*i).encode()
					if _, err := p.conn.Write(b[:]); err != nil {
						return int(i), err
					}
				}
				return n, nil
			})
			id += 2 * n
			// The session sends the SYN of each Open and one RST for each
			// stream that it refused.
			syns, rsts := 0, 0
			for range 2 * n {
				switch got := p.read(); got.Flags {
				case flagSYN:
					syns++
				case flagRST:
					rsts++
				default:
					t.Fatalf("the session sent %+v, want a SYN or an RST", got)
				}
			}
			if syns != n || rsts != n {
				t.Fatalf("the session sent %d SYN and %d RST, want %d of each", syns, rsts, n)
			}
			await(t, "Open", opened)
			await(t, "the peer", wrote)
		}
	})
	// The other parts of the frame that opened the stream, and the frames
	// that follow for the stream, are those of a stream that is not known:
	// the session reads a payload and drops it, and ignores FIN and RST. It
	// sends one RST for each SYN.
	rejected := []struct {
		name  string
		write func(p *peer, id uint32)
	}{
		{"SYN on a data frame", func(p *peer, id uint32) {
			p.write(header{Type: typeData, Flags: flagSYN, StreamID: id, Length: 5})
			p.writeBytes([]byte("hello"))
		}},
		{"SYN and FIN", func(p *peer, id uint32) {
			p.write(header{Type: typeWindowUpdate, Flags: flagSYN | flagFIN, StreamID: id})
		}},
		{"SYN and RST", func(p *peer, id uint32) {
			p.write(header{Type: typeWindowUpdate, Flags: flagSYN | flagRST, StreamID: id})
		}},
		{"SYN, then data and FIN", func(p *peer, id uint32) {
			p.write(syn(id))
			p.writeData(id, []byte("hello"))
			p.write(fin(id))
		}},
		{"SYN, then RST", func(p *peer, id uint32) {
			p.write(syn(id))
			p.write(rst(id))
		}},
	}
	for _, r := range rejected {
		t.Run(r.name, func(t *testing.T) {
			conn, p := newPeer(t)
			Client(conn)

			id := fillAcceptQueue(p)
			r.write(p, id)
			p.expectFrame(rst(id))
			// The reply to this ping is the next frame: the session sent
			// one RST only, and is at a frame boundary.
			p.write(ping(9))
			p.expectFrame(pingReply(9))
		})
	}
	// The checks of a frame that opens a stream come before the check of
	// the queue: these frames break the protocol also when the queue is
	// full.
	violations := []struct {
		name  string
		frame func(id uint32) header
	}{
		{"stream that the peer opened before", func(uint32) header { return syn(2) }},
		{"ID of the wrong kind", func(id uint32) header { return syn(id + 1) }},
		{"data frame that is too long", func(id uint32) header {
			return header{Type: typeData, Flags: flagSYN, StreamID: id, Length: maxWindow + 1}
		}},
	}
	for _, v := range violations {
		t.Run(v.name+" while the queue is full", func(t *testing.T) {
			conn, p := newPeer(t)
			Client(conn)

			id := fillAcceptQueue(p)
			p.write(v.frame(id))
			p.expectEnd()
			expectOneClose(t, conn)
		})
	}
}

// TestSYNFlood checks that a peer that opens streams and reads nothing ends
// the session: the RSTs that cannot go out have the same limit as the replies
// to pings.
func TestSYNFlood(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, p := newPeer(t)
		Client(conn)

		n := flood(t, p, acceptBacklog+maxPending, func(i int) header { return syn(2 + 2*uint32(i)) })
		if n < acceptBacklog+minPending {
			t.Fatalf("the session ended after %d streams, want %d or more: %d that wait for Accept and %d that get an RST", n, acceptBacklog+minPending, acceptBacklog, minPending)
		}
		expectOneClose(t, conn)
	})
}

// TestSYNBurst checks a peer that opens more streams at one time than
// acceptQueue and sendQueue hold, and reads late. The session continues, and
// each stream above acceptBacklog gets its RST.
func TestSYNBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)
		id := fillAcceptQueue(p)

		const refused = 3 * sendBacklog
		p.conn.SetWriteDeadline(time.Time{})
		go func() {
			for i := range uint32(refused) {
				b := syn(id + 2*i).encode()
				p.conn.Write(b[:])
			}
		}()
		time.Sleep(enqueueTimeout - time.Second)
		if n := len(s.sendQueue); n != sendBacklog {
			t.Errorf("%d frames wait in sendQueue, want %d", n, sendBacklog)
		}

		// Close needs streamsLock. A wait for that lock would stop the clock
		// of the bubble, so call Close only if the lock is free.
		closed := s.streamsLock.TryLock()
		if closed {
			s.streamsLock.Unlock()
			st.Close()
		} else {
			t.Error("the session holds streamsLock while it waits for space in sendQueue")
		}

		// The RST of Close is somewhere between the others.
		for i := uint32(0); i < refused; {
			switch got := p.read(); {
			case got == rst(1) && closed:
				closed = false
			case got == rst(id+2*i):
				i++
			default:
				t.Fatalf("the session sent %+v, want the RST of stream %d", got, id+2*i)
			}
		}
		if closed {
			p.expectFrame(rst(1))
		}
		expectAlive(t, s)
		p.write(ping(9))
		p.expectFrame(pingReply(9))
	})
}

// TestSessionGoroutines checks that a session leaves no goroutine behind
// when it has ended. Nothing on the connection shows that, so the test counts
// the goroutines of the program.
func TestSessionGoroutines(t *testing.T) {
	const sessions = 20
	states := []struct {
		name    string
		prepare func(s *Session, p *peer)
	}{
		{"session that did nothing", func(*Session, *peer) {}},
		{"replies that wait", func(_ *Session, p *peer) {
			for v := range uint32(5) {
				p.write(ping(v))
			}
		}},
		// One stream more than the queue holds, and its RST waits.
		{"full accept queue", func(_ *Session, p *peer) {
			id := fillAcceptQueue(p)
			p.write(syn(id))
			p.sync()
		}},
		// One reply is in a write, sendQueue is full, and the receive
		// goroutine waits with one more.
		{"full send queue", func(_ *Session, p *peer) {
			for v := range uint32(sendBacklog + 2) {
				p.write(ping(v))
			}
		}},
		{"Accept that waits", func(s *Session, _ *peer) {
			go s.Accept()
		}},
	}
	for _, st := range states {
		t.Run(st.name, func(t *testing.T) {
			before := runtime.NumGoroutine()
			for range sessions {
				conn, p := newPeer(t)
				s := Client(conn)
				st.prepare(s, p)
				closeSession(t, s)
			}
			// The goroutines of a session end a moment after Close returns.
			deadline := time.Now().Add(wait)
			for runtime.NumGoroutine() > before {
				if time.Now().After(deadline) {
					t.Fatalf("%d goroutines before %d sessions, %d after their Close: the sessions left goroutines behind", before, sessions, runtime.NumGoroutine())
				}
				time.Sleep(time.Millisecond)
			}
		})
	}
}

// TestSessionIdle checks that the goroutines of a session wait when there is
// nothing to do. A goroutine that looks again and again if there is work uses
// a whole CPU, and nothing on the connection shows that, so the test looks at
// the state of the goroutines.
func TestSessionIdle(t *testing.T) {
	states := []struct {
		name    string
		prepare func(s *Session, p *peer)
	}{
		{"session that did nothing", func(*Session, *peer) {}},
		{"after a ping", func(_ *Session, p *peer) {
			p.write(ping(1))
			p.expectFrame(pingReply(1))
		}},
		{"replies that wait", func(_ *Session, p *peer) {
			for v := range uint32(5) {
				p.write(ping(v))
			}
		}},
	}
	for _, st := range states {
		t.Run(st.name, func(t *testing.T) {
			conn, p := newPeer(t)
			st.prepare(Client(conn), p)

			// A goroutine needs a moment to finish its work. One that never
			// waits is busy each time that the test looks.
			deadline := time.Now().Add(wait)
			for {
				busy := busyGoroutines()
				if len(busy) == 0 {
					return
				}
				if time.Now().After(deadline) {
					t.Fatalf("the session has nothing to do, but a goroutine of it never waits:\n%s", busy[0])
				}
				time.Sleep(time.Millisecond)
			}
		})
	}
}

// busyGoroutines returns the stacks of the goroutines that execute a method
// of Session and do not wait for anything.
func busyGoroutines() []string {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	var busy []string
	for _, g := range strings.Split(string(buf), "\n\n") {
		// The first line is like "goroutine 7 [select]:".
		first, _, _ := strings.Cut(g, "\n")
		if !strings.Contains(first, "[runn") { // running or runnable
			continue
		}
		if strings.Contains(g, "mux.(*Session).") {
			busy = append(busy, g)
		}
	}
	return busy
}

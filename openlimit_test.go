package mux

import (
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// The peer answers each stream that Open starts: with RST when it refuses the
// stream, or with ACK or another frame when its program has the stream. At most
// acceptBacklog streams can be without an answer or an RST from Close. Then Open
// waits, so the accept queue of a peer with the same limit is never full.

// fillOpen opens acceptBacklog streams that the peer does not answer. The IDs
// are 1, 3, 5, ..., so s must be from Client.
func fillOpen(t *testing.T, s *Session, p *peer) []*Stream {
	t.Helper()
	var streams []*Stream
	for i := range uint32(acceptBacklog) {
		streams = append(streams, openStream(t, s, p, 1+2*i))
	}
	return streams
}

// afterFill is the ID of the first stream after those of fillOpen.
const afterFill = 1 + 2*acceptBacklog

// TestOpenWaits checks that Open waits when acceptBacklog streams have no
// answer, and that nothing else in the session waits for that.
func TestOpenWaits(t *testing.T) {
	t.Run("one stream too many", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		fillOpen(t, s, p)

		open := start(s.Open)
		p.expectQuiet("256 streams have no answer")
		waiting(t, "Open with 256 streams that have no answer", open)
	})
	t.Run("the session continues", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		fillOpen(t, s, p)

		open := start(s.Open)
		waiting(t, "Open with 256 streams that have no answer", open)

		st := acceptStream(t, s, p, 2)
		p.writeData(2, []byte("hello"))
		expectData(t, st, []byte("hello"))
		p.write(ping(1))
		p.expectFrame(pingReply(1))
		waiting(t, "Open with 256 streams that have no answer", open)
	})
	// Streams that the peer opens do not count.
	t.Run("streams of the peer", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		fillAcceptQueue(p)
		openStream(t, s, p, 1)
	})
	ends := []struct {
		name string
		end  func(t *testing.T, s *Session, p *peer)
	}{
		{"Close of the session", func(t *testing.T, s *Session, _ *peer) { closeSession(t, s) }},
		{"the peer closes the connection", func(_ *testing.T, _ *Session, p *peer) { p.conn.Close() }},
	}
	for _, e := range ends {
		t.Run(e.name, func(t *testing.T) {
			conn, p := newPeer(t)
			s := Client(conn)
			fillOpen(t, s, p)

			var opens []<-chan result[*Stream]
			for range 3 {
				opens = append(opens, start(s.Open))
			}
			waiting(t, "Open with 256 streams that have no answer", opens...)
			e.end(t, s, p)
			for _, open := range opens {
				expectErr(t, "Open that waits", open, ErrSessionClosed)
			}
			expectErr(t, "Open after the end", start(s.Open), ErrSessionClosed)
		})
	}
}

// TestOpenContinues checks which frames are the answer to a stream. Each
// stream gets one answer, so it lets one Open continue, whatever follows.
func TestOpenContinues(t *testing.T) {
	// closeAndRead calls Close on st. The peer reads the RST.
	closeAndRead := func(t *testing.T, st *Stream, p *peer) {
		t.Helper()
		c := startClose(st)
		p.expectFrame(rst(st.id))
		await(t, "Close", c)
	}
	tests := []struct {
		name string
		// events happens with acceptBacklog streams that have no answer. st
		// is stream 1.
		events func(t *testing.T, st *Stream, p *peer)
		answer bool
	}{
		{"ACK", func(_ *testing.T, _ *Stream, p *peer) { p.write(ack(1)) }, true},
		{"ACK on a data frame", func(_ *testing.T, _ *Stream, p *peer) {
			p.write(header{Type: typeData, Flags: flagACK, StreamID: 1, Length: 5})
			p.writeBytes([]byte("hello"))
		}, true},
		{"RST", func(_ *testing.T, _ *Stream, p *peer) { p.write(rst(1)) }, true},
		{"two ACKs", func(_ *testing.T, _ *Stream, p *peer) {
			p.write(ack(1))
			p.write(ack(1))
		}, true},
		{"ACK, then RST", func(_ *testing.T, _ *Stream, p *peer) {
			p.write(ack(1))
			p.write(rst(1))
		}, true},
		{"ACK and RST on one frame", func(_ *testing.T, _ *Stream, p *peer) {
			p.write(header{Type: typeWindowUpdate, Flags: flagACK | flagRST, StreamID: 1})
		}, true},
		{"ACK, then Close", func(t *testing.T, st *Stream, p *peer) {
			p.write(ack(1))
			p.sync()
			closeAndRead(t, st, p)
		}, true},
		// The RST takes the stream out of the accept queue of the peer.
		{"Close without an answer", func(t *testing.T, st *Stream, p *peer) { closeAndRead(t, st, p) }, true},
		{"Close, then ACK", func(t *testing.T, st *Stream, p *peer) {
			closeAndRead(t, st, p)
			p.write(ack(1))
		}, true},
		{"Close, then RST", func(t *testing.T, st *Stream, p *peer) {
			closeAndRead(t, st, p)
			p.write(rst(1))
		}, true},
		{"Close, then two ACKs", func(t *testing.T, st *Stream, p *peer) {
			closeAndRead(t, st, p)
			p.write(ack(1))
			p.write(ack(1))
		}, true},
		// Only a program that has the stream sends these frames.
		{"window update", func(_ *testing.T, _ *Stream, p *peer) {
			p.write(header{Type: typeWindowUpdate, StreamID: 1, Length: 1000})
		}, true},
		{"data", func(_ *testing.T, _ *Stream, p *peer) { p.writeData(1, []byte("hello")) }, true},
		{"FIN", func(_ *testing.T, _ *Stream, p *peer) { p.write(fin(1)) }, true},
		// These frames are for no stream from Open.
		{"ACK for a stream that nobody opened", func(_ *testing.T, _ *Stream, p *peer) { p.write(ack(afterFill + 100)) }, false},
		{"ACK for a stream of the peer", func(_ *testing.T, _ *Stream, p *peer) {
			p.write(syn(2))
			p.write(ack(2))
		}, false},
		{"RST for a stream of the peer", func(_ *testing.T, _ *Stream, p *peer) {
			p.write(syn(2))
			p.write(rst(2))
		}, false},
		{"reply to a ping", func(_ *testing.T, _ *Stream, p *peer) { p.write(pingReply(1)) }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn, p := newPeer(t)
			s := Client(conn)
			streams := fillOpen(t, s, p)

			tt.events(t, streams[0], p)
			p.sync()
			if tt.answer {
				openStream(t, s, p, afterFill)
			}
			open := start(s.Open)
			p.expectQuiet("256 streams have no answer")
			waiting(t, "Open with 256 streams that have no answer", open)
		})
	}

	// The Opens wait before the answers arrive.
	t.Run("three answers for three Opens that wait", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		fillOpen(t, s, p)

		var opens []<-chan result[*Stream]
		for range 3 {
			opens = append(opens, start(s.Open))
		}
		waiting(t, "Open with 256 streams that have no answer", opens...)

		want := map[header]bool{sentSYN(afterFill): true, sentSYN(afterFill + 2): true, sentSYN(afterFill + 4): true}
		for _, answer := range []header{ack(5), rst(1), ack(3)} {
			p.write(answer)
			got := p.read()
			if !want[got] {
				t.Fatalf("the session sent %+v, want one SYN for each of the streams %d, %d and %d", got, afterFill, afterFill+2, afterFill+4)
			}
			delete(want, got)
		}
		for _, open := range opens {
			awaitStream(t, "Open", open)
		}
	})
	// The peer can answer before the write of the SYN returns.
	t.Run("ACK before Open returns", func(t *testing.T) {
		inner, p := newPeer(t)
		conn := &heldConn{ReadWriteCloser: inner, release: make(chan struct{})}
		s := Client(conn)
		for i := range uint32(acceptBacklog - 1) {
			openStream(t, s, p, 1+2*i)
		}

		const last = afterFill - 2
		conn.hold.Store(true)
		open := start(s.Open)
		p.expectFrame(sentSYN(last))
		p.write(ack(last))
		p.sync()
		conn.hold.Store(false)
		close(conn.release)
		awaitStream(t, "Open", open)

		// The last stream has its answer, so there is room for one more.
		openStream(t, s, p, afterFill)
		open = start(s.Open)
		p.expectQuiet("256 streams have no answer")
		waiting(t, "Open with 256 streams that have no answer", open)
	})
	// One stream after the other: the limit is for the streams without an
	// answer, not for all the streams of a session.
	t.Run("many streams with an answer", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		for i := range uint32(3 * acceptBacklog) {
			openStream(t, s, p, 1+2*i)
			p.write(ack(1 + 2*i))
		}
		// No frame shows what the session keeps, so this reads its field. An
		// entry for each stream that was ever open would use more and more
		// memory.
		p.write(ack(afterFill + 10000))
		p.sync()
		s.streamsLock.Lock()
		defer s.streamsLock.Unlock()
		if n := len(s.unansweredOpens); n != 0 {
			t.Fatalf("the session keeps %d entries for streams without an answer, want 0", n)
		}
	})
}

// heldConn is a connection on which a Write returns late: the peer has the
// bytes, but while hold is true Write waits for release before it returns.
type heldConn struct {
	io.ReadWriteCloser
	hold    atomic.Bool
	release chan struct{}
}

func (c *heldConn) Write(b []byte) (int, error) {
	hold := c.hold.Load()
	n, err := c.ReadWriteCloser.Write(b)
	if hold {
		<-c.release
	}
	return n, err
}

// TestBacklogPair connects two sessions. The client opens more streams than
// the server holds for Accept. The last Open waits until the server accepts
// one, and all the streams work.
func TestBacklogPair(t *testing.T) {
	a, b := newConnPair(t)
	client, server := Client(a), Server(b)

	var opened, accepted []*Stream
	for range acceptBacklog {
		opened = append(opened, awaitStream(t, "Open", start(client.Open)))
	}
	open := start(client.Open)
	waiting(t, "Open with 256 streams that have no answer", open)

	accepted = append(accepted, awaitStream(t, "Accept", start(server.Accept)))
	opened = append(opened, awaitStream(t, "Open", open))
	for range acceptBacklog {
		accepted = append(accepted, awaitStream(t, "Accept", start(server.Accept)))
	}
	for _, i := range []int{0, 1, acceptBacklog} {
		writeAll(t, opened[i], []byte("hello"))
		expectData(t, accepted[i], []byte("hello"))
	}
}

// TestOpenBurst opens many more streams than the backlog at the same time, as
// a tunnel does when many connections arrive together. The server accepts
// them one after the other. No stream is refused and the sessions continue.
func TestOpenBurst(t *testing.T) {
	const streams = 2000
	bursts := []struct {
		name string
		// use is what the client does with a stream from Open.
		use func(st *Stream) error
	}{
		{"each stream gets data", func(st *Stream) error {
			defer st.Close()
			_, err := st.Read(make([]byte, 1))
			return err
		}},
		// The client closes streams that the server has not accepted yet.
		{"each stream gets a Close", func(st *Stream) error { return st.Close() }},
	}
	for _, burst := range bursts {
		t.Run(burst.name, func(t *testing.T) {
			a, b := tcpPair(t)
			client, server := Client(a), Server(b)
			go func() {
				for {
					st, err := server.Accept()
					if err != nil {
						return
					}
					go func() {
						st.Write([]byte("x"))
						st.Read(make([]byte, 1))
						st.Close()
					}()
				}
			}()

			errs := make(chan error, streams)
			var wg sync.WaitGroup
			for range streams {
				wg.Go(func() {
					st, err := client.Open()
					if err == nil {
						err = burst.use(st)
					}
					if err != nil {
						errs <- err
					}
				})
			}
			done := make(chan struct{})
			go func() {
				wg.Wait()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(5 * wait):
				t.Fatalf("the %d streams did not finish within %v", streams, 5*wait)
			}
			if n := len(errs); n != 0 {
				t.Fatalf("%d of %d streams failed, the first one with: %v", n, streams, <-errs)
			}

			// The session still works.
			st := awaitStream(t, "Open", start(client.Open))
			expectData(t, st, []byte("x"))
		})
	}
}

// TestAcceptAfterRST fills the accept queue. An RST for a stream in it makes
// room for one more stream, and the other streams keep their order.
func TestAcceptAfterRST(t *testing.T) {
	conn, p := newPeer(t)
	s := Client(conn)
	next := fillAcceptQueue(p)

	p.write(rst(4))
	p.write(syn(next))
	p.expectQuiet("the queue has room after the RST")
	p.write(syn(next + 2))
	p.expectFrame(rst(next + 2))

	for id := uint32(2); id <= next; id += 2 {
		if id == 4 {
			continue
		}
		accept := start(s.Accept)
		p.expectFrame(sentACK(id))
		awaitStream(t, "Accept", accept)
	}
}

// TestAcceptOrder opens streams one after the other and closes most of them
// immediately. Accept is slower, so the queue is full of streams that ended.
// It must return the other streams in the order in which they were opened.
func TestAcceptOrder(t *testing.T) {
	a, b := tcpPair(t)
	client, server := Client(a), Server(b)
	defer client.Close()
	defer server.Close()
	go func() {
		for i := 0; ; i++ {
			st, err := client.Open()
			if err != nil {
				return
			}
			if i%4 != 0 {
				st.Close()
			}
		}
	}()

	last := uint32(0)
	for range 5000 {
		st := awaitStream(t, "Accept", start(server.Accept))
		if st.id < last {
			t.Fatalf("Accept returned stream %d after stream %d", st.id, last)
		}
		last = st.id
		time.Sleep(20 * time.Microsecond)
	}
}

// TestMessagesBeforeAccept sends a message on each stream and then calls
// CloseWrite and Close, before the server calls Accept. No message is lost.
func TestMessagesBeforeAccept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := newConnPair(t)
		client, server := Client(a), Server(b)
		defer client.Close()
		defer server.Close()

		send := func() (*Stream, error) {
			st, err := client.Open()
			if err != nil {
				return nil, err
			}
			if _, err := fmt.Fprintf(st, "message %d", st.id); err != nil {
				return nil, err
			}
			if err := st.CloseWrite(); err != nil {
				return nil, err
			}
			return st, st.Close()
		}
		for range acceptBacklog {
			if _, err := send(); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		last := start(send)
		synctest.Wait() // Let the last Open run until it returns or needs an ACK.

		for i := range uint32(acceptBacklog + 1) {
			st := awaitStream(t, "Accept", start(server.Accept))
			if want := 2*i + 1; st.id != want {
				t.Fatalf("Accept returned stream %d, want %d (client ended=%t, server ended=%t)", st.id, want, client.isEnded(), server.isEnded())
			}
			expectAll(t, st, fmt.Appendf(nil, "message %d", st.id))
			st.Close()
		}
		awaitStream(t, "last send", last)
	})
}

// TestCloseBeforeAnswer calls CloseWrite and Close on a stream that the peer has
// not answered. The stream keeps its slot, and the RST waits for the answer.
func TestCloseBeforeAnswer(t *testing.T) {
	tests := []struct {
		name   string
		answer header
		rst    bool
	}{
		{"ACK", ack(1), true},
		{"window update", header{Type: typeWindowUpdate, StreamID: 1, Length: 1000}, true},
		{"FIN", fin(1), false},
		{"RST", rst(1), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn, p := newPeer(t)
			s := Client(conn)
			st := fillOpen(t, s, p)[0]
			cw := startCloseWrite(st)
			p.expectFrame(fin(1))
			await(t, "CloseWrite", cw)
			await(t, "Close", startClose(st))

			open := start(s.Open)
			p.expectQuiet("the peer has not answered")
			waiting(t, "Open with 256 streams that have no answer", open)

			p.write(tt.answer)
			want := map[header]bool{sentSYN(afterFill): true}
			if tt.rst {
				want[rst(1)] = true
			}
			for len(want) > 0 {
				got := p.read()
				if !want[got] {
					t.Fatalf("the session sent %+v, want one of %+v", got, want)
				}
				delete(want, got)
			}
			awaitStream(t, "Open", open)
			p.expectQuiet("the stream has its answer")
		})
	}
}

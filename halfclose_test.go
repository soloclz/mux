package mux

import (
	"bytes"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

// Frame headers that end one direction of a stream, as hashicorp/yamux and
// libp2p/go-yamux write them, captured from the wire.
var (
	finStream1 = [headerSize]byte{0, 1, 0, 4, 0, 0, 0, 1, 0, 0, 0, 0}
	finStream2 = [headerSize]byte{0, 1, 0, 4, 0, 0, 0, 2, 0, 0, 0, 0}
)

// fin returns the header that tells the session that the peer sends no more
// data on stream id.
func fin(id uint32) header {
	return header{Type: typeWindowUpdate, Flags: flagFIN, StreamID: id}
}

// sync returns when the session has dealt with all frames that the peer sent
// before. It sends a frame that the session ignores: the session reads it only
// after it has finished the frame before it.
func (p *peer) sync() {
	p.t.Helper()
	p.write(header{Type: typeWindowUpdate, StreamID: 99999})
}

// startCloseWrite calls st.CloseWrite in a new goroutine.
func startCloseWrite(st *Stream) <-chan result[struct{}] {
	return start(func() (struct{}, error) { return struct{}{}, st.CloseWrite() })
}

// closeWrite calls st.CloseWrite. Use it only when something reads the
// connection at the same time, such as a second session.
func closeWrite(t *testing.T, st *Stream) {
	t.Helper()
	await(t, "CloseWrite", startCloseWrite(st))
}

// expectEOF fails the test if the next Read from st does not return 0 and
// io.EOF. io.Copy compares the error with ==, so the test does that too.
func expectEOF(t *testing.T, st *Stream) {
	t.Helper()
	buf := make([]byte, 16)
	select {
	case r := <-start(func() (int, error) { return st.Read(buf) }):
		if r.v != 0 || r.err != io.EOF {
			t.Fatalf("Read returned (%d, %v) with bytes %q, want (0, io.EOF)", r.v, r.err, buf[:max(r.v, 0)])
		}
	case <-time.After(wait):
		t.Fatalf("Read did not return io.EOF within %v", wait)
	}
}

// expectAll fails the test if the bytes from st up to io.EOF are not want.
func expectAll(t *testing.T, st *Stream, want []byte) {
	t.Helper()
	got := await(t, "the reads up to io.EOF", start(func() ([]byte, error) { return io.ReadAll(st) }))
	if !bytes.Equal(got, want) {
		if len(want) <= 32 {
			t.Fatalf("the reads up to io.EOF returned %q, want %q", got, want)
		}
		t.Fatalf("the reads up to io.EOF returned %d bytes, want the %d bytes that the peer wrote", len(got), len(want))
	}
}

// TestCloseWrite checks the frame that CloseWrite sends.
func TestCloseWrite(t *testing.T) {
	t.Run("stream from Open", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		cw := startCloseWrite(st)
		p.expect(finStream1)
		await(t, "CloseWrite", cw)
	})
	t.Run("stream from Accept", func(t *testing.T) {
		conn, p := newPeer(t)
		st := acceptStream(t, Client(conn), p, 2)

		cw := startCloseWrite(st)
		p.expect(finStream2)
		await(t, "CloseWrite", cw)
	})
	t.Run("after data", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		w := startWrite(st, []byte("hello"))
		if got := p.readData(1, 5); string(got) != "hello" {
			t.Fatalf("the session sent %q, want %q", got, "hello")
		}
		awaitWrite(t, w, []byte("hello"))

		cw := startCloseWrite(st)
		p.expect(finStream1)
		await(t, "CloseWrite", cw)
	})
}

// TestAfterCloseWrite checks what a stream does after CloseWrite: it sends
// nothing more, and it continues to receive.
func TestAfterCloseWrite(t *testing.T) {
	// halfClosed returns stream 1 of a new session after CloseWrite.
	halfClosed := func(t *testing.T) (*Session, *Stream, *peer) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)
		cw := startCloseWrite(st)
		p.expect(finStream1)
		await(t, "CloseWrite", cw)
		return s, st, p
	}

	t.Run("Write returns ErrWriteClosed", func(t *testing.T) {
		_, st, p := halfClosed(t)

		w := startWrite(st, []byte("late"))
		p.expectQuiet("Write after CloseWrite")
		select {
		case r := <-w:
			if r.v != 0 || !errors.Is(r.err, ErrWriteClosed) {
				t.Fatalf("Write after CloseWrite returned (%d, %v), want (0, ErrWriteClosed)", r.v, r.err)
			}
		case <-time.After(wait):
			t.Fatalf("Write after CloseWrite did not return within %v", wait)
		}
	})
	t.Run("second CloseWrite sends nothing", func(t *testing.T) {
		_, st, p := halfClosed(t)

		cw := startCloseWrite(st)
		p.expectQuiet("second CloseWrite")
		await(t, "second CloseWrite", cw)
	})
	// CloseWrite ends one direction only.
	t.Run("Read continues", func(t *testing.T) {
		_, st, p := halfClosed(t)

		p.writeData(1, []byte("reply"))
		expectData(t, st, []byte("reply"))
	})
	t.Run("other stream continues", func(t *testing.T) {
		s, _, p := halfClosed(t)
		other := openStream(t, s, p, 3)

		w := startWrite(other, []byte("hello"))
		if got := p.readData(3, 5); string(got) != "hello" {
			t.Fatalf("the session sent %q, want %q", got, "hello")
		}
		awaitWrite(t, w, []byte("hello"))
	})
}

// TestCloseWriteConcurrent calls CloseWrite from two goroutines while eight
// goroutines write to the same stream. On the connection, the FIN is the last
// frame of the stream and there is only one: each Write either sends its data
// before the FIN or returns ErrWriteClosed.
func TestCloseWriteConcurrent(t *testing.T) {
	endWhileWriting(t, (*Stream).CloseWrite, fin(1), ErrWriteClosed, true)
}

// endWhileWriting calls end from two goroutines while eight goroutines write
// to the same stream. It fails the test unless the session sends the frame
// mark one time only, each Write either sends its data or returns stopped,
// and all calls return.
//
// If markIsLast is true, mark must also be the last frame of the stream: the
// data of each Write that returns no error comes before it. A session that
// tests "has the stream ended?" and writes the frame as two separate steps
// passes that most of the time, so there are many rounds.
func endWhileWriting(t *testing.T, end func(*Stream) error, mark header, stopped error, markIsLast bool) {
	t.Helper()
	for round := range 50 {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		// Each writer sends one byte at a time until Write fails, and
		// returns the number of calls that returned no error.
		var calls []<-chan result[int]
		for range 8 {
			calls = append(calls, start(func() (int, error) {
				for n := 0; ; n++ {
					if _, err := st.Write([]byte{'x'}); errors.Is(err, stopped) {
						return n, nil
					} else if err != nil {
						return n, err
					}
				}
			}))
		}
		endNow := make(chan struct{})
		for range 2 {
			calls = append(calls, start(func() (int, error) {
				<-endNow
				return 0, end(st)
			}))
		}
		// When all calls have returned, the session sends no more data for
		// stream 1. A new stream marks that point on the connection. Only the
		// RST can come after it, because Close does not wait for the RST.
		finished := start(func() (int, error) {
			written := 0
			for _, c := range calls {
				r := <-c
				if r.err != nil {
					return 0, r.err
				}
				written += r.v
			}
			_, err := s.Open()
			return written, err
		})

		endAt := 1 + round*7%40
		received, sawMark, sawSYN := 0, false, false
		for !sawSYN || !sawMark && !markIsLast {
			h := p.read()
			isData := !sawSYN && h.Type == typeData && h.StreamID == 1 && h.Flags == 0 && h.Length > 0
			switch {
			case h == sentSYN(3):
				sawSYN = true
			case h == mark && !sawMark:
				sawMark = true
			case isData && !(sawMark && markIsLast):
				received += len(p.readPayload(h.Length))
				if received == endAt {
					close(endNow)
				}
				if received > 100_000 {
					t.Fatalf("round %d: Write continues: the peer got %d bytes", round, received)
				}
			case sawMark:
				t.Fatalf("round %d: the session sent %+v after %+v", round, h, mark)
			default:
				t.Fatalf("round %d: the session sent %+v, want a data frame for stream 1 or %+v", round, h, mark)
			}
		}
		if !sawMark {
			t.Fatalf("round %d: all calls returned, but the session did not send %+v", round, mark)
		}
		if written := await(t, "the calls on the stream", finished); written != received {
			t.Fatalf("round %d: Write returned no error for %d bytes, but the peer got %d bytes", round, written, received)
		}
	}
}

// TestReadEOF checks that Read returns io.EOF when the peer has sent FIN and
// Read has returned all data that arrived before it.
func TestReadEOF(t *testing.T) {
	t.Run("FIN", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.writeBytes(finStream1[:])
		expectEOF(t, st)
	})
	t.Run("stream from Accept", func(t *testing.T) {
		conn, p := newPeer(t)
		st := acceptStream(t, Client(conn), p, 2)

		p.writeBytes(finStream2[:])
		expectEOF(t, st)
	})
	// Data that arrived before the FIN is not lost.
	t.Run("data, then FIN", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.writeData(1, []byte("hello"))
		p.write(fin(1))
		p.sync()
		expectData(t, st, []byte("hello"))
		expectEOF(t, st)
	})
	t.Run("Read waits when the FIN arrives", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		buf := make([]byte, 16)
		r := start(func() (int, error) { return st.Read(buf) })
		select {
		case res := <-r:
			t.Fatalf("Read returned (%d, %v) before the peer sent anything", res.v, res.err)
		case <-time.After(quiet):
		}

		p.write(fin(1))
		select {
		case res := <-r:
			if res.v != 0 || res.err != io.EOF {
				t.Fatalf("Read returned (%d, %v), want (0, io.EOF)", res.v, res.err)
			}
		case <-time.After(wait):
			t.Fatalf("Read did not return within %v after the FIN", wait)
		}
	})
	// The end of the data does not go away: each later Read reports it again.
	t.Run("io.EOF again", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.write(fin(1))
		for range 3 {
			expectEOF(t, st)
		}
	})
	// The FIN of the peer ends one direction only.
	t.Run("Write continues", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.write(fin(1))
		expectEOF(t, st)

		w := startWrite(st, []byte("reply"))
		if got := p.readData(1, 5); string(got) != "reply" {
			t.Fatalf("the session sent %q, want %q", got, "reply")
		}
		awaitWrite(t, w, []byte("reply"))
	})
	t.Run("other stream continues", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)
		other := openStream(t, s, p, 3)

		p.write(fin(1))
		expectEOF(t, st)
		p.writeData(3, []byte("hello"))
		expectData(t, other, []byte("hello"))
	})
}

// TestFINFrames checks the other frames that can carry FIN, and the frames
// that the peer must not send after it.
func TestFINFrames(t *testing.T) {
	// The specification allows FIN on a data frame. The payload of that frame
	// comes before the end of the data. The peer sends the first byte of the
	// payload with the header and the other bytes later: a session that
	// records the FIN before it has the payload returns io.EOF too early.
	t.Run("FIN on a data frame", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		h := header{Type: typeData, Flags: flagFIN, StreamID: 1, Length: 5}.encode()
		p.writeBytes(append(h[:], 'h'))
		buf := make([]byte, 5)
		r := start(func() (int, error) { return io.ReadFull(st, buf) })
		select {
		case res := <-r:
			t.Fatalf("Read returned (%d, %v) before the payload arrived", res.v, res.err)
		case <-time.After(quiet):
		}
		p.writeBytes([]byte("ello"))
		await(t, "Read", r)
		if string(buf) != "hello" {
			t.Fatalf("Read returned %q, want %q", buf, "hello")
		}
		expectEOF(t, st)
	})
	t.Run("FIN on a data frame with a truncated payload", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.writeFrame(header{Type: typeData, Flags: flagFIN, StreamID: 1, Length: 2}, []byte("x"))
		p.conn.Close()
		expectErr(t, "Read", startRead(st, 2), ErrSessionClosed)
	})
	t.Run("FIN on a data frame without payload", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.write(header{Type: typeData, Flags: flagFIN, StreamID: 1})
		expectEOF(t, st)
	})
	// The peer opens a stream and ends its direction with one frame.
	t.Run("SYN and FIN", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		p.write(header{Type: typeWindowUpdate, Flags: flagSYN | flagFIN, StreamID: 2})
		accept := start(s.Accept)
		p.expect(ackStream2)
		expectEOF(t, awaitStream(t, "Accept", accept))
	})
	t.Run("SYN, data and FIN", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		p.writeFrame(header{Type: typeData, Flags: flagSYN | flagFIN, StreamID: 2, Length: 5}, []byte("hello"))
		accept := start(s.Accept)
		p.expect(ackStream2)
		st := awaitStream(t, "Accept", accept)
		expectData(t, st, []byte("hello"))
		expectEOF(t, st)
	})
	// The peer does not wait for the ACK before it sends all its data.
	t.Run("FIN before Accept", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		p.write(syn(2))
		p.writeData(2, []byte("hello"))
		p.write(fin(2))
		accept := start(s.Accept)
		p.expect(ackStream2)
		st := awaitStream(t, "Accept", accept)
		expectData(t, st, []byte("hello"))
		expectEOF(t, st)
	})
	t.Run("FIN for an unknown stream", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.write(fin(98))
		p.writeData(1, []byte("hello"))
		expectData(t, st, []byte("hello"))
	})
	// After io.EOF, Read must not return data. The session reads the payload
	// of a data frame that arrives after the FIN, and ignores it.
	t.Run("data after FIN", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)
		other := openStream(t, s, p, 3)

		p.write(fin(1))
		p.writeData(1, []byte("late!"))
		p.sync()
		expectEOF(t, st)

		p.writeData(3, []byte("hello"))
		expectData(t, other, []byte("hello"))
	})
	t.Run("second FIN", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)
		other := openStream(t, s, p, 3)

		p.write(fin(1))
		p.write(fin(1))
		p.sync()
		expectEOF(t, st)

		p.writeData(3, []byte("hello"))
		expectData(t, other, []byte("hello"))
	})
}

// TestHalfClose sends a request and a reply between two sessions. Each side
// reads up to io.EOF, which arrives when the other side calls CloseWrite.
func TestHalfClose(t *testing.T) {
	a, b := newConnPair(t)
	client, server := Client(a), Server(b)

	for _, dir := range []struct {
		name     string
		from, to *Session
	}{
		{"stream from the client", client, server},
		{"stream from the server", server, client},
	} {
		t.Run(dir.name, func(t *testing.T) {
			x, y := streamPair(t, dir.from, dir.to)
			request, reply := pattern(1, 100*1024), pattern(2, 200*1024)

			writeAll(t, x, request)
			closeWrite(t, x)
			expectAll(t, y, request)

			writeAll(t, y, reply)
			closeWrite(t, y)
			expectAll(t, x, reply)
		})
	}
}

// tcpPair returns the two ends of a TCP connection on the loopback interface.
// The test closes both ends when it finishes.
func tcpPair(t *testing.T) (dialed, accepted *net.TCPConn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	accept := start(ln.Accept)
	d, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	a := await(t, "accept", accept)
	t.Cleanup(func() {
		d.Close()
		a.Close()
	})
	return d.(*net.TCPConn), a.(*net.TCPConn)
}

// TestRelayHalfClose runs a TCP tunnel with a session in the middle:
//
//	app <-TCP-> relay <-stream-> [client session ... server session] <-stream-> relay <-TCP-> target
//
// The app sends a request and closes its write side. The target reads up to
// io.EOF and only then sends the reply. The app must get all of the reply.
// Without CloseWrite on the stream, relay closes the stream when the request
// ends, and the reply is lost. Each relay calls Close on its stream when the
// two directions have ended: that Close must not send an RST, which can
// arrive before the other relay has read all of the reply.
func TestRelayHalfClose(t *testing.T) {
	conns := []struct {
		name string
		pair func(t *testing.T) (a, b io.ReadWriteCloser)
	}{
		{"session over net.Pipe", newConnPair},
		{"session over TCP", func(t *testing.T) (io.ReadWriteCloser, io.ReadWriteCloser) {
			a, b := tcpPair(t)
			return a, b
		}},
	}
	for _, c := range conns {
		t.Run(c.name, func(t *testing.T) {
			a, b := c.pair(t)
			x, y := streamPair(t, Client(a), Server(b))

			app, appSide := tcpPair(t)
			targetSide, target := tcpPair(t)
			deadline := time.Now().Add(wait)
			app.SetDeadline(deadline)
			target.SetDeadline(deadline)

			run := func(p, q io.ReadWriteCloser) <-chan result[struct{}] {
				return start(func() (struct{}, error) { return struct{}{}, relay(p, q) })
			}
			near := run(appSide, x)
			far := run(y, targetSide)

			request, reply := pattern(1, 100*1024), pattern(2, 200*1024)

			if _, err := app.Write(request); err != nil {
				t.Fatalf("the app writes the request: %v", err)
			}
			if err := app.CloseWrite(); err != nil {
				t.Fatalf("the app closes its write side: %v", err)
			}

			got, err := io.ReadAll(target)
			if err != nil {
				t.Fatalf("the target reads the request up to io.EOF: %v (got %d of %d bytes)", err, len(got), len(request))
			}
			if !bytes.Equal(got, request) {
				t.Fatalf("the target got %d bytes, want the %d bytes of the request", len(got), len(request))
			}
			if _, err := target.Write(reply); err != nil {
				t.Fatalf("the target writes the reply: %v", err)
			}
			if err := target.Close(); err != nil {
				t.Fatalf("the target closes: %v", err)
			}

			got, err = io.ReadAll(app)
			if err != nil {
				t.Fatalf("the app reads the reply up to io.EOF: %v (got %d of %d bytes)", err, len(got), len(reply))
			}
			if !bytes.Equal(got, reply) {
				t.Fatalf("the app got %d bytes, want the %d bytes of the reply", len(got), len(reply))
			}

			await(t, "relay on the side of the app", near)
			await(t, "relay on the side of the target", far)
		})
	}
}

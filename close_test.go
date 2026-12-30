package mux

import (
	"bytes"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"
)

// Frame headers that end a stream in the two directions at once, as
// hashicorp/yamux and libp2p/go-yamux write them, captured from the wire.
var (
	rstStream1 = [headerSize]byte{0, 1, 0, 8, 0, 0, 0, 1, 0, 0, 0, 0}
	rstStream2 = [headerSize]byte{0, 1, 0, 8, 0, 0, 0, 2, 0, 0, 0, 0}
)

// rst returns the header that tells the session that the peer has ended
// stream id in the two directions.
func rst(id uint32) header {
	return header{Type: typeWindowUpdate, Flags: flagRST, StreamID: id}
}

// startClose calls st.Close in a new goroutine.
func startClose(st *Stream) <-chan result[struct{}] {
	return start(func() (struct{}, error) { return struct{}{}, st.Close() })
}

// closeStream calls st.Close. Use it only when something reads the connection
// at the same time, such as a second session.
func closeStream(t *testing.T, st *Stream) {
	t.Helper()
	await(t, "Close", startClose(st))
}

// expectErr fails the test if the call that start began does not return want
// in time.
func expectErr[T any](t *testing.T, what string, ch <-chan result[T], want error) {
	t.Helper()
	select {
	case r := <-ch:
		if !errors.Is(r.err, want) {
			t.Fatalf("%s returned (%v, %v), want the error %q", what, r.v, r.err, want)
		}
	case <-time.After(wait):
		t.Fatalf("%s did not return within %v, want the error %q", what, wait, want)
	}
}

// startRead calls st.Read with a buffer of n bytes in a new goroutine.
func startRead(st *Stream, n int) <-chan result[int] {
	return start(func() (int, error) { return st.Read(make([]byte, n)) })
}

// waiting fails the test if one of the calls returns in the next moment.
func waiting[T any](t *testing.T, what string, calls ...<-chan result[T]) {
	t.Helper()
	time.Sleep(quiet)
	for _, c := range calls {
		select {
		case r := <-c:
			t.Fatalf("%s returned (%v, %v) too early", what, r.v, r.err)
		default:
		}
	}
}

// streamCount returns the number of streams that the session keeps.
//
// This is the only helper that reads fields of Session: no frame shows
// whether a session still keeps a stream that has ended.
func streamCount(s *Session) int {
	s.streamsLock.Lock()
	defer s.streamsLock.Unlock()
	return len(s.streams)
}

// TestClose checks the frame that Close sends for a stream that has not ended
// in the two directions.
func TestClose(t *testing.T) {
	t.Run("stream from Open", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		c := startClose(st)
		p.expect(rstStream1)
		await(t, "Close", c)
	})
	t.Run("stream from Accept", func(t *testing.T) {
		conn, p := newPeer(t)
		st := acceptStream(t, Client(conn), p, 2)

		c := startClose(st)
		p.expect(rstStream2)
		await(t, "Close", c)
	})
	t.Run("after data", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		w := startWrite(st, []byte("hello"))
		if got := p.readData(1, 5); string(got) != "hello" {
			t.Fatalf("the session sent %q, want %q", got, "hello")
		}
		awaitWrite(t, w, []byte("hello"))

		c := startClose(st)
		p.expect(rstStream1)
		await(t, "Close", c)
	})
	// CloseWrite ended one direction. The peer has not ended the other one.
	t.Run("after CloseWrite", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		cw := startCloseWrite(st)
		p.expect(finStream1)
		await(t, "CloseWrite", cw)

		c := startClose(st)
		p.expect(rstStream1)
		await(t, "Close", c)
	})
	// The peer ended one direction. This end has not ended the other one.
	t.Run("after the FIN of the peer", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.write(fin(1))
		p.sync()

		c := startClose(st)
		p.expect(rstStream1)
		await(t, "Close", c)
	})
}

// TestCloseFinished checks that Close sends nothing when there is nothing to
// tell the peer: the two directions have ended, or Close ran before.
func TestCloseFinished(t *testing.T) {
	t.Run("CloseWrite, then the FIN of the peer", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		cw := startCloseWrite(st)
		p.expect(finStream1)
		await(t, "CloseWrite", cw)
		p.write(fin(1))
		p.sync()

		c := startClose(st)
		p.expectQuiet("Close after the two directions ended")
		await(t, "Close", c)
	})
	t.Run("the FIN of the peer, then CloseWrite", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.write(fin(1))
		cw := startCloseWrite(st)
		p.expect(finStream1)
		await(t, "CloseWrite", cw)
		p.sync()

		c := startClose(st)
		p.expectQuiet("Close after the two directions ended")
		await(t, "Close", c)
	})
	// Data that nothing read does not change what the peer must know.
	t.Run("with data that nothing read", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.writeData(1, []byte("hello"))
		p.write(fin(1))
		cw := startCloseWrite(st)
		p.expect(finStream1)
		await(t, "CloseWrite", cw)
		p.sync()

		c := startClose(st)
		p.expectQuiet("Close after the two directions ended")
		await(t, "Close", c)
	})
	t.Run("second Close", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		c := startClose(st)
		p.expect(rstStream1)
		await(t, "Close", c)

		c = startClose(st)
		p.expectQuiet("second Close")
		await(t, "second Close", c)
	})
}

// TestCloseWhileFINArrives runs Close at the same time as the FIN of the peer
// arrives. Close can send the RST or not, because the FIN can arrive before or
// after Close looks at the stream: the two results are correct. The test is
// for the race detector, which reports a Close that reads the state of the
// stream while the receive goroutine changes it.
func TestCloseWhileFINArrives(t *testing.T) {
	for range 50 {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)
		cw := startCloseWrite(st)
		p.expect(finStream1)
		await(t, "CloseWrite", cw)

		// Close sends one frame or none. Read the first frame in a goroutine,
		// so that Close can return in the two cases.
		first := start(func() (header, error) {
			var b [headerSize]byte
			p.conn.SetReadDeadline(time.Now().Add(wait))
			if _, err := io.ReadFull(p.conn, b[:]); err != nil {
				return header{}, err
			}
			return decodeHeader(b)
		})
		c := startClose(st)
		p.write(fin(1))
		await(t, "Close", c)

		// The SYN of stream 3 marks the end of what Close sent.
		o := start(s.Open)
		h := await(t, "read a frame from the session", first)
		if h == rst(1) {
			h = p.read()
		}
		if h != sentSYN(3) {
			t.Fatalf("the session sent frame %+v, want the RST of stream 1 or nothing, then the SYN of stream 3", h)
		}
		awaitStream(t, "Open", o)
	}
}

// TestAfterClose checks what a stream does after Close.
func TestAfterClose(t *testing.T) {
	// closed returns stream 1 of a new session after Close.
	closed := func(t *testing.T) (*Session, *Stream, *peer) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)
		c := startClose(st)
		p.expect(rstStream1)
		await(t, "Close", c)
		return s, st, p
	}

	t.Run("Read returns ErrStreamClosed", func(t *testing.T) {
		_, st, _ := closed(t)

		expectErr(t, "Read after Close", startRead(st, 16), ErrStreamClosed)
		expectErr(t, "second Read after Close", startRead(st, 16), ErrStreamClosed)
	})
	t.Run("Read waits when Close runs", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		r := startRead(st, 16)
		waiting(t, "Read", r)

		c := startClose(st)
		p.expect(rstStream1)
		await(t, "Close", c)
		expectErr(t, "Read", r, ErrStreamClosed)
	})
	// Close wakes Read before it sends the RST: a connection that is slow to
	// take the RST must not keep Read waiting.
	t.Run("Read returns before the peer reads the RST", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		r := startRead(st, 16)
		waiting(t, "Read", r)

		c := startClose(st)
		expectErr(t, "Read", r, ErrStreamClosed)
		p.expect(rstStream1)
		await(t, "Close", c)
	})
	// Read can start at any moment while Close runs. The race detector checks
	// that the two use the state of the stream safely.
	t.Run("Read starts while Close runs", func(t *testing.T) {
		for range 50 {
			conn, p := newPeer(t)
			st := openStream(t, Client(conn), p, 1)

			c := startClose(st)
			r := startRead(st, 16)
			p.expect(rstStream1)
			await(t, "Close", c)
			expectErr(t, "Read", r, ErrStreamClosed)
		}
	})
	// Close does not wait until Read has taken the data that arrived.
	t.Run("data that nothing read", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.writeData(1, []byte("hello"))
		p.sync()
		c := startClose(st)
		p.expect(rstStream1)
		await(t, "Close", c)

		expectErr(t, "Read after Close", startRead(st, 16), ErrStreamClosed)
	})
	// The receive goroutine can find the stream for an RST just before Close
	// removes it, and handle the RST after Close. The first one sets the
	// error. The moment between the two is too short to hit from the
	// connection, so the test takes the place of the receive goroutine.
	t.Run("an RST that is handled after Close", func(t *testing.T) {
		_, st, _ := closed(t)
		st.receiveRST()

		expectErr(t, "Read", startRead(st, 16), ErrStreamClosed)
		expectErr(t, "Write", startWrite(st, []byte("late")), ErrStreamClosed)
		expectErr(t, "CloseWrite", startCloseWrite(st), ErrStreamClosed)
	})
	// Close sends nothing when the two directions ended, but the stream is
	// closed in the same way.
	t.Run("Close after the two directions ended", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.writeData(1, []byte("hello"))
		p.write(fin(1))
		cw := startCloseWrite(st)
		p.expect(finStream1)
		await(t, "CloseWrite", cw)
		p.sync()
		await(t, "Close", startClose(st))

		expectErr(t, "Read after Close", startRead(st, 16), ErrStreamClosed)
		expectErr(t, "second Read after Close", startRead(st, 16), ErrStreamClosed)
	})
	t.Run("Write returns ErrStreamClosed", func(t *testing.T) {
		_, st, p := closed(t)

		w := startWrite(st, []byte("late"))
		p.expectQuiet("Write after Close")
		expectErr(t, "Write after Close", w, ErrStreamClosed)
	})
	t.Run("CloseWrite returns ErrStreamClosed", func(t *testing.T) {
		_, st, p := closed(t)

		cw := startCloseWrite(st)
		p.expectQuiet("CloseWrite after Close")
		expectErr(t, "CloseWrite after Close", cw, ErrStreamClosed)
	})
	// The peer can send frames for the stream until it reads the RST. The
	// session ignores them.
	t.Run("frames for the closed stream", func(t *testing.T) {
		s, _, p := closed(t)
		other := openStream(t, s, p, 3)

		p.writeData(1, []byte("late!"))
		p.write(fin(1))
		p.write(rst(1))
		p.expectQuiet("frames for a stream after Close")

		p.writeData(3, []byte("hello"))
		expectData(t, other, []byte("hello"))
	})
	// Close runs while the session reads the payload of a data frame for the
	// stream. The session reads the other bytes of the payload: the next
	// frame starts after them.
	t.Run("Close in the middle of a data frame", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)
		other := openStream(t, s, p, 3)

		h := header{Type: typeData, StreamID: 1, Length: 5}.encode()
		p.writeBytes(append(h[:], 'h'))
		c := startClose(st)
		p.expect(rstStream1)
		await(t, "Close", c)
		p.writeBytes([]byte("ello"))

		p.writeData(3, []byte("hello"))
		expectData(t, other, []byte("hello"))
		expectErr(t, "Read after Close", startRead(st, 16), ErrStreamClosed)
	})
	t.Run("other stream continues", func(t *testing.T) {
		s, _, p := closed(t)
		other := openStream(t, s, p, 3)

		w := startWrite(other, []byte("hello"))
		if got := p.readData(3, 5); string(got) != "hello" {
			t.Fatalf("the session sent %q, want %q", got, "hello")
		}
		awaitWrite(t, w, []byte("hello"))
		p.writeData(3, []byte("reply"))
		expectData(t, other, []byte("reply"))
	})
}

// TestRST checks what a stream does when the peer sends RST: the peer called
// Close before the two directions ended.
func TestRST(t *testing.T) {
	t.Run("Read returns ErrStreamReset", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.writeBytes(rstStream1[:])
		expectErr(t, "Read after the RST", startRead(st, 16), ErrStreamReset)
		expectErr(t, "second Read after the RST", startRead(st, 16), ErrStreamReset)
	})
	t.Run("stream from Accept", func(t *testing.T) {
		conn, p := newPeer(t)
		st := acceptStream(t, Client(conn), p, 2)

		p.writeBytes(rstStream2[:])
		expectErr(t, "Read after the RST", startRead(st, 16), ErrStreamReset)
	})
	t.Run("Read waits when the RST arrives", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		r := startRead(st, 16)
		waiting(t, "Read", r)
		p.write(rst(1))
		expectErr(t, "Read", r, ErrStreamReset)
	})
	// An RST is not an orderly end. Data that arrived before it and that
	// nothing read is dropped.
	t.Run("data that nothing read", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.writeData(1, []byte("hello"))
		p.write(rst(1))
		p.sync()
		expectErr(t, "Read after the RST", startRead(st, 16), ErrStreamReset)
	})
	// The peer called CloseWrite and then Close. The FIN tells that all the
	// data arrived, so only Write fails.
	t.Run("RST after FIN", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.writeData(1, []byte("hello"))
		p.write(fin(1))
		p.write(rst(1))
		p.sync()
		expectErr(t, "Write after the RST", startWrite(st, []byte("late")), ErrStreamReset)
		expectData(t, st, []byte("hello"))
		expectEOF(t, st)
	})
	// Close drops the data, so io.EOF would tell the program that it has read
	// all of it.
	t.Run("RST after FIN, then Close", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.writeData(1, []byte("hello"))
		p.write(fin(1))
		p.write(rst(1))
		p.sync()
		await(t, "Close", startClose(st))
		expectErr(t, "Read after Close", startRead(st, 16), ErrStreamReset)
	})
	// The session handles the RST first and drops the data. The FIN must not
	// change the error to io.EOF.
	t.Run("RST and FIN on one frame", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.writeData(1, []byte("hello"))
		p.write(header{Type: typeWindowUpdate, Flags: flagRST | flagFIN, StreamID: 1})
		p.sync()
		expectErr(t, "Read after the RST", startRead(st, 16), ErrStreamReset)
	})
	t.Run("Write returns ErrStreamReset", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.write(rst(1))
		p.sync()
		w := startWrite(st, []byte("late"))
		p.expectQuiet("Write after the RST")
		expectErr(t, "Write after the RST", w, ErrStreamReset)
	})
	t.Run("CloseWrite returns ErrStreamReset", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.write(rst(1))
		p.sync()
		cw := startCloseWrite(st)
		p.expectQuiet("CloseWrite after the RST")
		expectErr(t, "CloseWrite after the RST", cw, ErrStreamReset)
	})
	// The peer has no stream to reset.
	t.Run("Close sends nothing", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.write(rst(1))
		p.sync()
		c := startClose(st)
		p.expectQuiet("Close after the RST")
		await(t, "Close after the RST", c)
	})
	// The session does not answer an RST: two sessions that answer each
	// other do not stop.
	t.Run("RST for an unknown stream", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.write(rst(98))
		p.expectQuiet("RST for an unknown stream")
		p.writeData(1, []byte("hello"))
		expectData(t, st, []byte("hello"))
	})
	// The stream is in the queue when the RST arrives. Accept returns it,
	// and the stream reports the RST.
	t.Run("RST before Accept", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		p.write(syn(2))
		p.write(rst(2))
		accept := start(s.Accept)
		p.expect(ackStream2)
		st := awaitStream(t, "Accept", accept)
		expectErr(t, "Read after the RST", startRead(st, 16), ErrStreamReset)
	})
	// The specification allows RST on a data frame. The session reads the
	// payload: the next frame starts after it.
	t.Run("RST on a data frame", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)
		other := openStream(t, s, p, 3)

		p.writeFrame(header{Type: typeData, Flags: flagRST, StreamID: 1, Length: 5}, []byte("hello"))
		p.writeData(3, []byte("hello"))
		expectData(t, other, []byte("hello"))
		expectErr(t, "Read after the RST", startRead(st, 16), ErrStreamReset)
	})
	// An RST on a data frame ends the stream when the header arrives. Read
	// does not wait for the payload and does not return it.
	t.Run("RST on a data frame, before the payload", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)
		other := openStream(t, s, p, 3)

		r := startRead(st, 16)
		waiting(t, "Read", r)

		h := header{Type: typeData, Flags: flagRST, StreamID: 1, Length: 5}
		b := h.encode()
		p.writeBytes(b[:])
		expectErr(t, "Read", r, ErrStreamReset)

		p.writeBytes([]byte("hello"))
		p.writeData(3, []byte("hello"))
		expectData(t, other, []byte("hello"))
		expectErr(t, "Read after the payload", startRead(st, 16), ErrStreamReset)
	})
	t.Run("frames after the RST", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)
		other := openStream(t, s, p, 3)

		p.write(rst(1))
		p.writeData(1, []byte("late!"))
		p.write(fin(1))
		p.write(rst(1))
		p.expectQuiet("frames for a stream after its RST")

		p.writeData(3, []byte("hello"))
		expectData(t, other, []byte("hello"))
		expectErr(t, "Read after the RST", startRead(st, 16), ErrStreamReset)
	})
	t.Run("other stream continues", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		openStream(t, s, p, 1)
		other := openStream(t, s, p, 3)

		p.write(rst(1))
		w := startWrite(other, []byte("hello"))
		if got := p.readData(3, 5); string(got) != "hello" {
			t.Fatalf("the session sent %q, want %q", got, "hello")
		}
		awaitWrite(t, w, []byte("hello"))
		p.writeData(3, []byte("reply"))
		expectData(t, other, []byte("reply"))
	})
}

// TestReadConcurrent checks that an event on a stream reaches all goroutines
// that wait in Read on it, not only one of them.
func TestReadConcurrent(t *testing.T) {
	// twoReads returns stream 1 of a new session and two calls of Read that
	// wait for it.
	twoReads := func(t *testing.T) (*Stream, *peer, []<-chan result[int]) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)
		reads := []<-chan result[int]{startRead(st, 1), startRead(st, 1)}
		waiting(t, "Read", reads...)
		return st, p, reads
	}

	// Each Read has room for one byte, and the frame has two.
	t.Run("data", func(t *testing.T) {
		_, p, reads := twoReads(t)

		p.writeData(1, []byte("ab"))
		for _, r := range reads {
			if n := await(t, "Read", r); n != 1 {
				t.Fatalf("Read returned %d bytes, want 1", n)
			}
		}
	})
	t.Run("FIN", func(t *testing.T) {
		_, p, reads := twoReads(t)

		p.write(fin(1))
		for _, r := range reads {
			expectErr(t, "Read", r, io.EOF)
		}
	})
	t.Run("RST", func(t *testing.T) {
		_, p, reads := twoReads(t)

		p.write(rst(1))
		for _, r := range reads {
			expectErr(t, "Read", r, ErrStreamReset)
		}
	})
	t.Run("Close", func(t *testing.T) {
		st, p, reads := twoReads(t)

		c := startClose(st)
		p.expect(rstStream1)
		await(t, "Close", c)
		for _, r := range reads {
			expectErr(t, "Read", r, ErrStreamClosed)
		}
	})
}

// TestRSTWhileWriteWaits sends an RST for a stream while a Write on that
// stream waits for the peer to read. The session must continue to read
// frames: a session that waits for the Write before it deals with the RST
// does not read while the peer does not read, and the two wait for each
// other forever.
func TestRSTWhileWriteWaits(t *testing.T) {
	conn, p := newPeer(t)
	st := openStream(t, Client(conn), p, 1)

	// The peer reads the header of the data frame and not its payload, so
	// this Write waits in the connection. The connection has no buffer: the
	// header that arrives shows that the Write is in progress.
	w := startWrite(st, []byte("hello"))
	if h, want := p.read(), (header{Type: typeData, StreamID: 1, Length: 5}); h != want {
		t.Fatalf("the session sent frame %+v, want %+v", h, want)
	}

	p.write(rst(1))
	p.sync()
	expectErr(t, "Read after the RST", startRead(st, 16), ErrStreamReset)

	// The frame of the Write that waits was on its way before the RST.
	if got := p.readPayload(5); string(got) != "hello" {
		t.Fatalf("the session sent %q, want %q", got, "hello")
	}
	awaitWrite(t, w, []byte("hello"))

	w = startWrite(st, []byte("late"))
	p.expectQuiet("Write after the RST")
	expectErr(t, "Write after the RST", w, ErrStreamReset)
}

// TestCloseConcurrent calls Close from two goroutines while eight goroutines
// write to the same stream. The session sends one RST, each Write either
// sends its data or returns ErrStreamClosed, and all calls return.
//
// The RST does not have to be the last frame of the stream: Close does not
// wait for a Write that is in progress, and the peer ignores the data frame
// of that Write.
func TestCloseConcurrent(t *testing.T) {
	endWhileWriting(t, (*Stream).Close, rst(1), ErrStreamClosed, false)
}

// TestCloseNoWait checks that Close returns while the connection takes no
// data, and that the RST goes out when the connection takes data again.
func TestCloseNoWait(t *testing.T) {
	conn, p := newPeer(t)
	s := Client(conn)
	st, other := openStream(t, s, p, 1), openStream(t, s, p, 3)

	// The peer does not read the payload, so the Write holds the connection.
	w := startWrite(st, []byte("hello"))
	if h, want := p.read(), (header{Type: typeData, StreamID: 1, Length: 5}); h != want {
		t.Fatalf("the session sent frame %+v, want %+v", h, want)
	}

	await(t, "Close of the stream with the Write", startClose(st))
	await(t, "Close of another stream", startClose(other))
	waiting(t, "Write", w)

	if got := p.readPayload(5); string(got) != "hello" {
		t.Fatalf("the session sent %q, want %q", got, "hello")
	}
	awaitWrite(t, w, []byte("hello"))

	// The two RSTs can come in any order.
	a, b := p.read(), p.read()
	if (a != rst(1) || b != rst(3)) && (a != rst(3) || b != rst(1)) {
		t.Fatalf("the session sent %+v and %+v, want one RST for each stream", a, b)
	}
}

// TestStreamRemoved checks that the session does not keep a stream that has
// ended. A session that keeps them uses more memory for each stream that it
// has carried.
func TestStreamRemoved(t *testing.T) {
	// expectCount fails the test if the session does not keep want streams.
	expectCount := func(t *testing.T, s *Session, want int) {
		t.Helper()
		if got := streamCount(s); got != want {
			t.Fatalf("the session keeps %d streams, want %d", got, want)
		}
	}

	t.Run("Close", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)
		openStream(t, s, p, 3)
		expectCount(t, s, 2)

		c := startClose(st)
		p.expect(rstStream1)
		await(t, "Close", c)
		expectCount(t, s, 1)
	})
	t.Run("Close after the two directions ended", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		cw := startCloseWrite(st)
		p.expect(finStream1)
		await(t, "CloseWrite", cw)
		p.write(fin(1))
		p.sync()

		await(t, "Close", startClose(st))
		expectCount(t, s, 0)
	})
	t.Run("RST", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		openStream(t, s, p, 1)
		openStream(t, s, p, 3)

		p.write(rst(1))
		p.sync()
		expectCount(t, s, 1)
	})
	t.Run("RST, then Close", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		p.write(rst(1))
		p.sync()
		await(t, "Close", startClose(st))
		expectCount(t, s, 0)
	})
	t.Run("stream from Accept", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := acceptStream(t, s, p, 2)

		c := startClose(st)
		p.expect(rstStream2)
		await(t, "Close", c)
		expectCount(t, s, 0)
	})
	// A peer that breaks the protocol can open a stream with an ID that it
	// used before. A second Close of the old stream, which relay does, must
	// not remove the new stream.
	t.Run("second Close after the peer uses the ID again", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		old := acceptStream(t, s, p, 2)

		c := startClose(old)
		p.expect(rstStream2)
		await(t, "Close", c)

		st := acceptStream(t, s, p, 2)
		c = startClose(old)
		p.expectQuiet("second Close")
		await(t, "second Close", c)
		expectCount(t, s, 1)

		p.writeData(2, []byte("hello"))
		expectData(t, st, []byte("hello"))
	})
	t.Run("Close after an RST and after the peer uses the ID again", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		old := acceptStream(t, s, p, 2)

		p.write(rst(2))
		st := acceptStream(t, s, p, 2)
		c := startClose(old)
		p.expectQuiet("Close after the RST")
		await(t, "Close", c)
		expectCount(t, s, 1)

		p.writeData(2, []byte("hello"))
		expectData(t, st, []byte("hello"))
	})
}

// TestAbort closes a stream on one session and checks what the other session
// sees.
func TestAbort(t *testing.T) {
	t.Run("Read of the peer", func(t *testing.T) {
		a, b := newConnPair(t)
		x, y := streamPair(t, Client(a), Server(b))

		r := startRead(y, 16)
		waiting(t, "Read", r)
		closeStream(t, x)
		expectErr(t, "Read on the other session", r, ErrStreamReset)
	})
	// The peer writes without end. It must not take long until Write fails.
	t.Run("Write of the peer", func(t *testing.T) {
		a, b := newConnPair(t)
		x, y := streamPair(t, Client(a), Server(b))

		w := start(func() (int, error) {
			total := 0
			for {
				n, err := y.Write(make([]byte, 4096))
				total += n
				if err != nil {
					return total, err
				}
			}
		})
		expectData(t, x, make([]byte, 4096))
		closeStream(t, x)
		expectErr(t, "Write on the other session", w, ErrStreamReset)
	})
	t.Run("other stream continues", func(t *testing.T) {
		a, b := newConnPair(t)
		client, server := Client(a), Server(b)
		x, _ := streamPair(t, client, server)
		x2, y2 := streamPair(t, client, server)

		closeStream(t, x)
		writeAll(t, x2, []byte("ping"))
		expectData(t, y2, []byte("ping"))
		writeAll(t, y2, []byte("pong"))
		expectData(t, x2, []byte("pong"))
	})
}

// TestRelayAbort runs a TCP tunnel with a session in the middle:
//
//	app <-TCP-> relay <-stream-> [client session ... server session] <-stream-> relay <-TCP-> target
//
// The target sends data without end, and the app closes its connection after
// it has read a part. The target must see its connection end soon: the Close
// of the stream on the side of the app reaches the relay on the side of the
// target as a failed Read or Write. Without the RST, the target sends into
// the tunnel until the session ends.
func TestRelayAbort(t *testing.T) {
	a, b := newConnPair(t)
	x, y := streamPair(t, Client(a), Server(b))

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
	if err := app.Close(); err != nil {
		t.Fatalf("the app closes: %v", err)
	}

	select {
	case r := <-sent:
		if r.err == nil {
			t.Fatalf("the target stopped without an error after %d bytes", r.v)
		}
	case <-time.After(wait):
		t.Fatalf("the target can still send %v after the app closed its connection", wait)
	}
	for name, r := range map[string]<-chan result[struct{}]{"app": near, "target": far} {
		select {
		case <-r:
		case <-time.After(wait):
			t.Fatalf("relay on the side of the %s did not return within %v", name, wait)
		}
	}
}

// bufferSize returns the number of bytes of memory that st holds for data
// that no Read took. Like streamCount it reads a field, because no frame and
// no method shows the number.
func bufferSize(st *Stream) int {
	st.stateLock.Lock()
	defer st.stateLock.Unlock()
	return st.unread.Cap()
}

// TestBufferReleased checks that a stream holds no memory for data after
// Close or an RST. No Read returns that data any more, but the program can
// keep the Stream for a long time, and a stream in the accept queue stays
// there until Accept takes it. A peer could fill 256 such streams with 256
// KiB each.
func TestBufferReleased(t *testing.T) {
	const size = 100_000
	// fill makes the peer send data that no Read takes.
	fill := func(t *testing.T, st *Stream, p *peer) {
		t.Helper()
		p.writeData(st.id, make([]byte, size))
		p.sync()
		if got := bufferSize(st); got < size {
			t.Fatalf("the stream holds %d bytes of memory for %d bytes of data", got, size)
		}
	}
	expectReleased := func(t *testing.T, st *Stream) {
		t.Helper()
		if got := bufferSize(st); got != 0 {
			t.Fatalf("the stream still holds %d bytes of memory, want 0", got)
		}
	}
	// closeAndRead calls Close on st. The peer reads the RST.
	closeAndRead := func(t *testing.T, st *Stream, p *peer) {
		t.Helper()
		c := startClose(st)
		p.expectFrame(rst(st.id))
		await(t, "Close", c)
	}

	t.Run("Close", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)
		fill(t, st, p)

		closeAndRead(t, st, p)
		expectReleased(t, st)
	})
	t.Run("Close after the two directions ended", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)
		fill(t, st, p)
		cw := startCloseWrite(st)
		p.expect(finStream1)
		await(t, "CloseWrite", cw)
		p.write(fin(1))
		p.sync()

		await(t, "Close", startClose(st))
		expectReleased(t, st)
	})
	t.Run("RST", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)
		fill(t, st, p)

		p.write(rst(1))
		p.sync()
		expectReleased(t, st)
	})
	t.Run("RST while the stream waits for Accept", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		p.write(syn(2))
		p.writeData(2, make([]byte, size))
		p.write(rst(2))
		p.sync()

		accept := start(s.Accept)
		p.expectFrame(sentACK(2))
		expectReleased(t, awaitStream(t, "Accept", accept))
	})
	// The payload arrives after the RST in the same frame has ended the
	// stream.
	t.Run("RST on a data frame", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.writeFrame(header{Type: typeData, Flags: flagRST, StreamID: 1, Length: size}, make([]byte, size))
		p.sync()
		expectReleased(t, st)
	})
	// The program keeps many streams open that have no data most of the time.
	bubble(t, "a stream that Read has emptied", func(t *testing.T) {
		conn, p := newPeer(t)
		created := time.Now()
		s := Client(conn)
		empty, full := openStream(t, s, p, 1), openStream(t, s, p, 3)
		fill(t, empty, p)
		fill(t, full, p)
		expectData(t, empty, make([]byte, size))

		p.nextPing(created)
		synctest.Wait()
		expectReleased(t, empty)
		expectData(t, full, make([]byte, size))
	})
	// The first write returns when the session has read the header and one
	// byte of the payload, so the session has already found the stream for
	// the frame when Close runs.
	t.Run("Close while a payload arrives", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		b := header{Type: typeData, StreamID: 1, Length: size}.encode()
		p.writeBytes(append(b[:], 0))
		closeAndRead(t, st, p)
		p.writeBytes(make([]byte, size-1))
		p.sync()
		expectReleased(t, st)
	})
	// Data that Read can still return stays.
	t.Run("FIN of the peer", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.writeData(1, []byte("hello"))
		p.write(fin(1))
		p.sync()
		expectAll(t, st, []byte("hello"))
	})
}

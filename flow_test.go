package mux

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"testing"
	"testing/synctest"
	"time"
)

// frameMax is the largest payload that Write puts in one data frame.
const frameMax = 32 * 1024

// minUpdate is the smallest window update that Read sends.
const minUpdate = fullWindow / 8

// update returns the header that gives stream id n more bytes of window.
func update(id uint32, n uint32) header {
	return header{Type: typeWindowUpdate, StreamID: id, Length: n}
}

// expectWrite fails the test if the Write that startWrite began does not
// return n and wantErr in time.
func expectWrite(t *testing.T, what string, w <-chan result[int], n int, wantErr error) {
	t.Helper()
	select {
	case r := <-w:
		if r.v != n || !errors.Is(r.err, wantErr) {
			t.Fatalf("%s returned (%d, %v), want (%d, %v)", what, r.v, r.err, n, wantErr)
		}
	case <-time.After(wait):
		t.Fatalf("%s did not return within %v, want (%d, %v)", what, wait, n, wantErr)
	}
}

// collect reads the frames that the session sends while a call runs, and
// returns what the call returned and the headers of the frames. Use it for a
// call that sends window updates: a write to the connection returns only when
// the peer reads it. The frames must have no payload.
func collect[T any](p *peer, what string, call <-chan result[T]) (T, []header) {
	p.t.Helper()
	var frames []header
	var part []byte
	limit := time.Now().Add(wait)
	for {
		select {
		case r := <-call:
			if r.err != nil {
				p.t.Fatalf("%s: %v", what, r.err)
			}
			if len(part) != 0 {
				p.t.Fatalf("%s returned, but the session sent only % x of a frame header", what, part)
			}
			return r.v, frames
		default:
		}
		if time.Now().After(limit) {
			p.t.Fatalf("%s did not return within %v", what, wait)
		}
		b := make([]byte, headerSize-len(part))
		p.conn.SetReadDeadline(time.Now().Add(5 * time.Millisecond))
		n, err := p.conn.Read(b)
		part = append(part, b[:n]...)
		if err != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
			p.t.Fatalf("read a frame from the session: %v", err)
		}
		if len(part) == headerSize {
			h, err := decodeHeader([headerSize]byte(part))
			if err != nil {
				p.t.Fatalf("the session sent frame % x: %v", part, err)
			}
			if h.Type == typeData && h.Length > 0 {
				p.t.Fatalf("the session sent %+v while %s ran, want no data", h, what)
			}
			frames = append(frames, h)
			part = nil
		}
	}
}

// granted returns the number of bytes that the window updates in frames give
// stream id. It fails the test if frames holds something else, or if an update
// gives less than minUpdate.
func granted(t *testing.T, frames []header, id uint32) int {
	t.Helper()
	total := 0
	for _, h := range frames {
		if h.Type != typeWindowUpdate || h.StreamID != id || h.Flags != 0 {
			t.Fatalf("the session sent %+v, want a window update for stream %d without flags", h, id)
		}
		if h.Length < minUpdate {
			t.Fatalf("the session sent a window update of %d bytes, want %d or more", h.Length, minUpdate)
		}
		total += int(h.Length)
	}
	return total
}

// TestWriteSplit checks that Write divides its bytes into data frames of at
// most 32 KiB, each as large as possible.
func TestWriteSplit(t *testing.T) {
	for _, c := range []struct {
		name   string
		size   int
		frames []uint32
	}{
		{"one byte less than 32 KiB", frameMax - 1, []uint32{frameMax - 1}},
		{"32 KiB", frameMax, []uint32{frameMax}},
		{"one byte more than 32 KiB", frameMax + 1, []uint32{frameMax, 1}},
		{"100 KiB", 100 * 1024, []uint32{frameMax, frameMax, frameMax, 4 * 1024}},
	} {
		t.Run(c.name, func(t *testing.T) {
			conn, p := newPeer(t)
			st := openStream(t, Client(conn), p, 1)

			b := pattern(1, c.size)
			w := startWrite(st, b)
			var got []byte
			for i, length := range c.frames {
				want := header{Type: typeData, StreamID: 1, Length: length}
				if h := p.read(); h != want {
					t.Fatalf("frame %d: the session sent %+v, want %+v", i+1, h, want)
				}
				got = append(got, p.readPayload(length)...)
			}
			if !bytes.Equal(got, b) {
				t.Fatal("the peer got bytes that are not the bytes that Write sent")
			}
			awaitWrite(t, w, b)
			p.expectQuiet("Write returned")
		})
	}
}

// TestWriteWhole calls Write two times on one stream at the same time. The
// bytes of one Write stay together: the frames of the other Write come before
// or after them.
func TestWriteWhole(t *testing.T) {
	conn, p := newPeer(t)
	st := openStream(t, Client(conn), p, 1)

	a, b := pattern(1, 100*1024), pattern(2, 100*1024)
	wa, wb := startWrite(st, a), startWrite(st, b)
	got := p.readData(1, len(a)+len(b))
	ab, ba := append(append([]byte{}, a...), b...), append(append([]byte{}, b...), a...)
	if !bytes.Equal(got, ab) && !bytes.Equal(got, ba) {
		t.Fatal("the peer got the bytes of the two Write calls mixed")
	}
	awaitWrite(t, wa, a)
	awaitWrite(t, wb, b)
}

// TestSendWindow checks that Write sends no more bytes than the window that
// the peer gave: 256 KiB at the start, and more with each window update.
func TestSendWindow(t *testing.T) {
	// The first thing to make: Write sends one window and then waits. No
	// window update comes, so the Write of this test never returns.
	t.Run("Write stops after one window", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		b := pattern(1, window+3000)
		w := startWrite(st, b)
		if got := p.readData(1, window); !bytes.Equal(got, b[:window]) {
			t.Fatal("the peer got bytes that are not the first bytes that Write sent")
		}
		p.expectQuiet("the window is empty")
		waiting(t, "Write", w)
	})
	// A Write of less than the window is not held back, and the next Write
	// has what is left of the window.
	t.Run("two Writes share one window", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		b := pattern(1, window-1000)
		w := startWrite(st, b)
		p.readData(1, len(b))
		awaitWrite(t, w, b)

		w = startWrite(st, pattern(2, 3000))
		p.readData(1, 1000)
		p.expectQuiet("the window is empty")
		waiting(t, "Write", w)
	})
	t.Run("Write waits when the window is empty", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		b := pattern(1, window+3000)
		w := startWrite(st, b)
		got := p.readData(1, window)
		p.expectQuiet("the window is empty")
		waiting(t, "Write", w)

		p.write(update(1, 1000))
		got = append(got, p.readData(1, 1000)...)
		p.expectQuiet("the window is empty again")

		// Two updates add up.
		p.write(update(1, 500))
		p.write(update(1, 1500))
		got = append(got, p.readData(1, 2000)...)
		if !bytes.Equal(got, b) {
			t.Fatal("the peer got bytes that are not the bytes that Write sent")
		}
		awaitWrite(t, w, b)
	})
	// Window that one Write does not use stays for the next Write.
	t.Run("more window than Write needs", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		b := pattern(1, window+3000)
		w := startWrite(st, b)
		p.readData(1, window)
		p.write(update(1, 10000))
		p.readData(1, 3000)
		awaitWrite(t, w, b)

		b = pattern(2, 7000)
		w = startWrite(st, b)
		p.readData(1, 7000)
		awaitWrite(t, w, b)

		w = startWrite(st, []byte{'x'})
		p.expectQuiet("the window is empty")
		p.write(update(1, 1))
		p.readData(1, 1)
		awaitWrite(t, w, []byte{'x'})
	})
	t.Run("window update before Write", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.write(update(1, 1000))
		p.sync()
		b := pattern(1, window+1000)
		w := startWrite(st, b)
		p.readData(1, len(b))
		awaitWrite(t, w, b)

		w = startWrite(st, []byte{'x'})
		p.expectQuiet("the window is empty")
		p.write(update(1, 1))
		p.readData(1, 1)
		awaitWrite(t, w, []byte{'x'})
	})
	// hashicorp/yamux with a larger stream window puts the extra window on
	// the frame that opens or accepts the stream.
	t.Run("window on the SYN of the peer", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		p.write(header{Type: typeWindowUpdate, Flags: flagSYN, StreamID: 2, Length: 1000})
		accept := start(s.Accept)
		p.expect(ackStream2)
		st := awaitStream(t, "Accept", accept)

		b := pattern(1, window+1000)
		w := startWrite(st, b)
		p.readData(2, len(b))
		awaitWrite(t, w, b)

		w = startWrite(st, []byte{'x'})
		p.expectQuiet("the window is empty")
		waiting(t, "Write", w)
	})
	t.Run("window on the ACK of the peer", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.write(header{Type: typeWindowUpdate, Flags: flagACK, StreamID: 1, Length: 1000})
		p.sync()
		b := pattern(1, window+1000)
		w := startWrite(st, b)
		p.readData(1, len(b))
		awaitWrite(t, w, b)

		w = startWrite(st, []byte{'x'})
		p.expectQuiet("the window is empty")
		waiting(t, "Write", w)
	})
	// A stream that waits for window does not stop another stream, and the
	// window of one stream is not the window of another.
	t.Run("each stream has its window", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)
		other := openStream(t, s, p, 3)

		w := startWrite(st, pattern(1, window+1))
		p.readData(1, window)
		p.expectQuiet("the window of stream 1 is empty")

		b := pattern(3, 100*1024)
		w3 := startWrite(other, b)
		if got := p.readData(3, len(b)); !bytes.Equal(got, b) {
			t.Fatal("the peer got bytes that are not the bytes that Write sent on stream 3")
		}
		awaitWrite(t, w3, b)

		p.write(update(3, 5))
		p.expectQuiet("the window update was for stream 3")
		waiting(t, "Write on stream 1", w)

		p.write(update(1, 1))
		p.readData(1, 1)
		if n := await(t, "Write on stream 1", w); n != window+1 {
			t.Fatalf("Write returned %d, want %d", n, window+1)
		}
	})
	t.Run("window update for a stream that is not known", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.write(update(9, 1000))
		p.sync()
		w := startWrite(st, pattern(1, window+1))
		p.readData(1, window)
		p.expectQuiet("the window update was for stream 9")
		waiting(t, "Write", w)
	})
	// The length of a data frame is the size of its payload. It gives no
	// window.
	t.Run("data from the peer gives no window", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.writeData(1, pattern(2, 1000))
		p.sync()
		w := startWrite(st, pattern(1, window+1))
		p.readData(1, window)
		p.expectQuiet("the peer sent data, not a window update")
		waiting(t, "Write", w)
	})
	t.Run("empty Write with an empty window", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		b := pattern(1, window)
		w := startWrite(st, b)
		p.readData(1, window)
		awaitWrite(t, w, b)

		awaitWrite(t, startWrite(st, nil), nil)
		p.expectQuiet("Write had no bytes")
	})
	// The receive goroutine must take a window update while Write waits in
	// the connection: Write holds its lock during that time.
	t.Run("window update while Write waits in the connection", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		b := pattern(1, window+1000)
		w := startWrite(st, b)
		// The header arrived and the payload did not: the Write is in
		// progress, because the connection has no buffer.
		h := p.read()
		if h.Type != typeData || h.StreamID != 1 || h.Length == 0 {
			t.Fatalf("the session sent %+v, want a data frame for stream 1", h)
		}
		p.write(update(1, 1000))
		p.sync()

		got := p.readPayload(h.Length)
		got = append(got, p.readData(1, len(b)-len(got))...)
		if !bytes.Equal(got, b) {
			t.Fatal("the peer got bytes that are not the bytes that Write sent")
		}
		awaitWrite(t, w, b)
	})
}

// blockedWrite returns stream 1 of a new session with a Write of 3000 bytes
// more than the window. The peer got a full window, and the Write waits for
// more.
func blockedWrite(t *testing.T) (*Stream, *peer, <-chan result[int]) {
	t.Helper()
	_, st, p, w := blockedSession(t)
	return st, p, w
}

// blockedSession is blockedWrite for a test that also needs the session.
func blockedSession(t *testing.T) (*Session, *Stream, *peer, <-chan result[int]) {
	t.Helper()
	conn, p := newPeer(t)
	s := Client(conn)
	st := openStream(t, s, p, 1)
	w := startWrite(st, pattern(1, window+3000))
	p.readData(1, window)
	p.expectQuiet("the window is empty")
	waiting(t, "Write", w)
	return s, st, p, w
}

// TestWriteWakes checks that a Write that waits for window returns when the
// stream ends, with the number of bytes that it sent before.
func TestWriteWakes(t *testing.T) {
	// Close does not wait for the Write: it sends the RST and returns.
	t.Run("Close", func(t *testing.T) {
		st, p, w := blockedWrite(t)

		c := startClose(st)
		p.expect(rstStream1)
		await(t, "Close", c)
		expectWrite(t, "Write", w, window, ErrStreamClosed)
		p.expectQuiet("Close returned")
	})
	t.Run("RST of the peer", func(t *testing.T) {
		_, p, w := blockedWrite(t)

		p.write(rst(1))
		expectWrite(t, "Write", w, window, ErrStreamReset)
		p.expectQuiet("the peer ended the stream")
	})
	// The stream can also end while the Write has window. The peer reads the
	// header of the first frame and not its payload, so the Write waits in
	// the connection while the stream ends. That frame is the last one.
	t.Run("RST of the peer while Write has window", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		w := startWrite(st, pattern(1, 3*frameMax))
		if h, want := p.read(), (header{Type: typeData, StreamID: 1, Length: frameMax}); h != want {
			t.Fatalf("the session sent frame %+v, want %+v", h, want)
		}
		p.write(rst(1))
		p.sync()
		p.readPayload(frameMax)
		expectWrite(t, "Write", w, frameMax, ErrStreamReset)
		p.expectQuiet("the peer ended the stream")
	})
	t.Run("Close while Write has window", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		w := startWrite(st, pattern(1, 3*frameMax))
		if h, want := p.read(), (header{Type: typeData, StreamID: 1, Length: frameMax}); h != want {
			t.Fatalf("the session sent frame %+v, want %+v", h, want)
		}

		// Close cannot send the RST before the frame of the Write is
		// complete. The Read shows that the stream is closed.
		c := startClose(st)
		expectErr(t, "Read", startRead(st, 16), ErrStreamClosed)
		p.readPayload(frameMax)
		p.expect(rstStream1)
		await(t, "Close", c)
		expectWrite(t, "Write", w, frameMax, ErrStreamClosed)
		p.expectQuiet("Close returned")
	})
	// The stream is closed from the moment that Close starts. A Close that
	// waits in the connection must not make other calls wait.
	t.Run("calls while Close waits in the connection", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		c := startClose(st)
		// One byte of the RST arrived: Close is in progress.
		got := p.readPayload(1)

		expectWrite(t, "Write", startWrite(st, []byte("late")), 0, ErrStreamClosed)
		expectErr(t, "CloseWrite", startCloseWrite(st), ErrStreamClosed)
		expectErr(t, "Read", startRead(st, 16), ErrStreamClosed)
		await(t, "second Close", startClose(st))

		got = append(got, p.readPayload(headerSize-1)...)
		if !bytes.Equal(got, rstStream1[:]) {
			t.Fatalf("the session sent % x, want % x", got, rstStream1)
		}
		await(t, "Close", c)
		p.expectQuiet("Close returned")
	})
}

// TestCloseWriteWaitsForWrite checks that the FIN stays the last frame of the
// stream when Write waits for window.
func TestCloseWriteWaitsForWrite(t *testing.T) {
	t.Run("FIN after the bytes of the Write", func(t *testing.T) {
		st, p, w := blockedWrite(t)

		cw := startCloseWrite(st)
		p.expectQuiet("Write has not sent all its bytes")
		waiting(t, "CloseWrite", cw)

		p.write(update(1, 3000))
		p.readData(1, 3000)
		p.expect(finStream1)
		if n := await(t, "Write", w); n != window+3000 {
			t.Fatalf("Write returned %d, want %d", n, window+3000)
		}
		await(t, "CloseWrite", cw)
	})
	t.Run("Close ends the two", func(t *testing.T) {
		st, p, w := blockedWrite(t)

		cw := startCloseWrite(st)
		waiting(t, "CloseWrite", cw)

		c := startClose(st)
		p.expect(rstStream1)
		await(t, "Close", c)
		expectWrite(t, "Write", w, window, ErrStreamClosed)
		expectErr(t, "CloseWrite", cw, ErrStreamClosed)
		p.expectQuiet("Close returned")
	})
}

// TestWindowConcurrent starts a Write at the same moment as something that
// changes whether it can send. The race detector checks that the two use the
// state of the stream safely.
func TestWindowConcurrent(t *testing.T) {
	t.Run("window update", func(t *testing.T) {
		for range 50 {
			conn, p := newPeer(t)
			st := openStream(t, Client(conn), p, 1)

			b := pattern(1, window+1000)
			w := startWrite(st, b)
			p.write(update(1, 1000))
			if got := p.readData(1, len(b)); !bytes.Equal(got, b) {
				t.Fatal("the peer got bytes that are not the bytes that Write sent")
			}
			awaitWrite(t, w, b)
		}
	})

	// ended runs one round: a Write of more than the window, and end at the
	// same time. The Write must return stopped, and the peer must get the
	// bytes that Write reported. rsts is the number of RST frames that the
	// session must send.
	ended := func(t *testing.T, end func(*Stream, *peer) <-chan result[struct{}], stopped error, rsts int) {
		t.Helper()
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)

		w := startWrite(st, pattern(1, window+1000))
		e := end(st, p)
		// When the calls have returned, the session sends no more data for
		// stream 1. A new stream marks that point on the connection. The RST
		// can come after it, because Close does not wait for the RST.
		finished := start(func() (int, error) {
			r := <-w
			if !errors.Is(r.err, stopped) {
				return r.v, fmt.Errorf("Write returned (%d, %v), want the error %q", r.v, r.err, stopped)
			}
			if er := <-e; er.err != nil {
				return r.v, er.err
			}
			_, err := s.Open()
			return r.v, err
		})

		received, sawRST, sawSYN := 0, 0, false
		for !sawSYN || sawRST < rsts {
			h := p.read()
			switch {
			case h == sentSYN(3):
				sawSYN = true
			case h == rst(1):
				sawRST++
			case !sawSYN && h.Type == typeData && h.StreamID == 1 && h.Flags == 0 && h.Length > 0:
				received += len(p.readPayload(h.Length))
			default:
				t.Fatalf("the session sent %+v, want a data frame or an RST for stream 1", h)
			}
		}
		if sawRST != rsts {
			t.Fatalf("the session sent %d RST frames, want %d", sawRST, rsts)
		}
		if written := await(t, "the calls on the stream", finished); written != received {
			t.Fatalf("Write returned %d, but the peer got %d bytes", written, received)
		}
	}
	t.Run("Close", func(t *testing.T) {
		for range 50 {
			ended(t, func(st *Stream, _ *peer) <-chan result[struct{}] { return startClose(st) }, ErrStreamClosed, 1)
		}
	})
	t.Run("RST of the peer", func(t *testing.T) {
		for range 50 {
			ended(t, func(_ *Stream, p *peer) <-chan result[struct{}] {
				p.write(rst(1))
				return start(func() (struct{}, error) { return struct{}{}, nil })
			}, ErrStreamReset, 0)
		}
	})
}

// TestRecvWindow checks that the session ends when the peer sends more data
// than the window of a stream allows. The session decides that when the
// header arrives: it does not read the payload first.
func TestRecvWindow(t *testing.T) {
	// over sends the header of a data frame with n bytes for stream id, and
	// no payload. The session must close the connection.
	over := func(p *peer, id uint32, n uint32) {
		p.t.Helper()
		h := header{Type: typeData, StreamID: id, Length: n}
		b := h.encode()
		p.writeBytes(b[:])
		p.expectClosed()
	}

	t.Run("one byte more than a full window", func(t *testing.T) {
		conn, p := newPeer(t)
		openStream(t, Client(conn), p, 1)

		p.writeData(1, pattern(1, fullWindow-56*1024))
		p.writeData(1, pattern(2, 56*1024))
		p.sync()
		over(p, 1, 1)
	})
	t.Run("a frame larger than the rest of the window", func(t *testing.T) {
		conn, p := newPeer(t)
		openStream(t, Client(conn), p, 1)

		p.writeData(1, pattern(1, 100*1024))
		p.sync()
		over(p, 1, fullWindow-100*1024+1)
	})
	t.Run("stream from the peer", func(t *testing.T) {
		conn, p := newPeer(t)
		acceptStream(t, Client(conn), p, 2)

		p.writeData(2, pattern(1, fullWindow))
		p.sync()
		over(p, 2, 1)
	})
	// A window update from the peer is window for this end to send. It does
	// not let the peer send more.
	t.Run("window update from the peer", func(t *testing.T) {
		conn, p := newPeer(t)
		openStream(t, Client(conn), p, 1)

		p.write(update(1, 1000))
		p.writeData(1, pattern(1, fullWindow))
		p.sync()
		over(p, 1, 1)
	})
	// Data on the frame that opens the stream counts. No Accept has taken the
	// stream, so the peer has only the window of the start.
	t.Run("data on the SYN", func(t *testing.T) {
		conn, p := newPeer(t)
		Client(conn)

		p.writeFrame(header{Type: typeData, Flags: flagSYN, StreamID: 2, Length: 100 * 1024}, pattern(1, 100*1024))
		p.sync()
		over(p, 2, window-100*1024+1)
	})
	t.Run("each stream has its window", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		openStream(t, s, p, 1)
		other := openStream(t, s, p, 3)

		p.writeData(1, pattern(1, fullWindow))
		p.writeData(3, pattern(3, 1000))
		expectData(t, other, pattern(3, 1000))
		over(p, 1, 1)
	})
}

// startReadFull calls Read with a buffer of size bytes, in a new goroutine,
// until it has n bytes.
func startReadFull(st *Stream, n, size int) <-chan result[[]byte] {
	return start(func() ([]byte, error) {
		var got []byte
		for len(got) < n {
			b := make([]byte, min(size, n-len(got)))
			m, err := st.Read(b)
			got = append(got, b[:m]...)
			if err != nil {
				return got, err
			}
		}
		return got, nil
	})
}

// TestWindowUpdate checks when Read gives window back to the peer: when it
// has taken minUpdate or more. The peer does not reply to the ping, so the
// session does not know the round trip and the window does not grow.
func TestWindowUpdate(t *testing.T) {
	// filled returns stream 1 of a new session after the peer sent a full
	// window of data.
	filled := func(t *testing.T) (*Stream, *peer, []byte) {
		t.Helper()
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)
		b := pattern(1, fullWindow)
		p.writeData(1, b)
		return st, p, b
	}

	t.Run("no update before Read", func(t *testing.T) {
		_, p, _ := filled(t)
		p.expectQuiet("nothing called Read")
	})
	t.Run("no update for less than minUpdate", func(t *testing.T) {
		st, p, b := filled(t)

		got := await(t, "Read", startReadFull(st, minUpdate-1, 4096))
		if !bytes.Equal(got, b[:minUpdate-1]) {
			t.Fatal("Read returned bytes that are not the bytes that the peer wrote")
		}
		p.expectQuiet("Read took less than minUpdate")
	})
	t.Run("update at minUpdate", func(t *testing.T) {
		st, p, b := filled(t)

		got, frames := collect(p, "Read", startReadFull(st, minUpdate, 4096))
		if !bytes.Equal(got, b[:minUpdate]) {
			t.Fatal("Read returned bytes that are not the bytes that the peer wrote")
		}
		if n := granted(t, frames, 1); n != minUpdate {
			t.Fatalf("the window updates give %d bytes, want %d", n, minUpdate)
		}
		p.expectQuiet("Read returned")
	})
	for _, size := range []int{1000, 4096, 100 * 1024, fullWindow} {
		t.Run(fmt.Sprintf("Read with a buffer of %d bytes", size), func(t *testing.T) {
			st, p, b := filled(t)

			got, frames := collect(p, "Read", startReadFull(st, fullWindow, size))
			if !bytes.Equal(got, b) {
				t.Fatal("Read returned bytes that are not the bytes that the peer wrote")
			}
			n := granted(t, frames, 1)
			if n > fullWindow {
				t.Fatalf("the window updates give %d bytes, but Read took %d", n, fullWindow)
			}
			if fullWindow-n >= minUpdate {
				t.Fatalf("the window updates give %d bytes after Read took %d, want more than %d", n, fullWindow, fullWindow-minUpdate)
			}

			// The peer can send what the updates gave, and not one byte more.
			if n > 0 {
				p.writeData(1, pattern(2, n))
				p.sync()
			}
			h := header{Type: typeData, StreamID: 1, Length: 1}
			hb := h.encode()
			p.writeBytes(hb[:])
			p.expectClosed()
		})
	}
	// After its FIN the peer sends no more data, so it has no use for window.
	// An update that Read sends then can only fail: the peer can have closed
	// the connection, and Read must still return the data that arrived.
	t.Run("no update after the FIN of the peer", func(t *testing.T) {
		st, p, b := filled(t)
		p.write(fin(1))
		p.sync()

		got := await(t, "Read", startReadFull(st, fullWindow, 4096))
		if !bytes.Equal(got, b) {
			t.Fatal("Read returned bytes that are not the bytes that the peer wrote")
		}
		expectEOF(t, st)
		p.expectQuiet("the peer sent its FIN")
	})
	// The last byte would trigger a window update if a waiting Read could
	// take it before the session records the FIN on the same frame.
	bubble(t, "no update for data with FIN", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		b := pattern(1, minUpdate-1)
		// One round seldom hits the race. All rounds together must take less
		// than keepAliveInterval, because expectQuiet fails on a ping.
		for round := range 100 {
			id := uint32(2*round + 1)
			st := openStream(t, s, p, id)
			p.writeData(id, b)
			expectData(t, st, b)

			var reads [16]<-chan result[[]byte]
			for i := range reads {
				reads[i] = start(func() ([]byte, error) { return io.ReadAll(st) })
			}
			synctest.Wait()
			p.writeFrame(header{Type: typeData, Flags: flagFIN, StreamID: id, Length: 1}, []byte("x"))
			p.expectQuiet("the last byte arrived with FIN")

			var got []byte
			for _, r := range reads {
				got = append(got, await(t, "ReadAll", r)...)
			}
			if string(got) != "x" {
				t.Fatalf("ReadAll returned %q in total, want %q", got, "x")
			}
		}
	})
	// Read must not hold the lock that the receive goroutine needs while it
	// writes the update to the connection.
	t.Run("the session takes frames while Read sends the update", func(t *testing.T) {
		st, p, b := filled(t)

		r := startReadFull(st, fullWindow, fullWindow)
		// One byte of the update arrived: Read is in the connection.
		first := p.readPayload(1)
		p.write(fin(1))
		p.sync()

		rest := p.readPayload(headerSize - 1)
		h, err := decodeHeader([headerSize]byte(append(first, rest...)))
		if err != nil || h.Type != typeWindowUpdate || h.StreamID != 1 || h.Flags != 0 {
			t.Fatalf("the session sent %+v (err: %v), want a window update for stream 1", h, err)
		}
		got, _ := collect(p, "Read", r)
		if !bytes.Equal(got, b) {
			t.Fatal("Read returned bytes that are not the bytes that the peer wrote")
		}
		expectEOF(t, st)
	})
	// A peer that obeys the window can send without end, as long as Read
	// takes the data.
	t.Run("8 MiB from a peer that obeys the window", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		b := pattern(1, 8*1024*1024)
		r := startReadFull(st, len(b), 32*1024)
		room := fullWindow
		for sent := 0; sent < len(b); {
			if room == 0 {
				h := p.read()
				if h.Type != typeWindowUpdate || h.StreamID != 1 || h.Flags != 0 || h.Length < minUpdate {
					t.Fatalf("the session sent %+v, want a window update of %d bytes or more for stream 1", h, minUpdate)
				}
				room += int(h.Length)
				if room > fullWindow {
					t.Fatalf("the session lets the peer send %d bytes, want %d at most", room, fullWindow)
				}
				continue
			}
			n := min(room, len(b)-sent, 60000)
			p.writeData(1, b[sent:sent+n])
			sent += n
			room -= n
		}
		got, frames := collect(p, "Read", r)
		if !bytes.Equal(got, b) {
			t.Fatal("Read returned bytes that are not the bytes that the peer wrote")
		}
		room += granted(t, frames, 1)
		if room > fullWindow || fullWindow-room >= minUpdate {
			t.Fatalf("the peer can send %d bytes after Read took all the data, want %d or less than %d fewer", room, fullWindow, minUpdate)
		}
	})
	t.Run("Read with an empty buffer", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		if n := await(t, "Read without data", start(func() (int, error) { return st.Read(nil) })); n != 0 {
			t.Fatalf("Read returned %d, want 0", n)
		}
		p.writeData(1, []byte("hello"))
		p.sync()
		if n := await(t, "Read with data", start(func() (int, error) { return st.Read(nil) })); n != 0 {
			t.Fatalf("Read returned %d, want 0", n)
		}
		expectData(t, st, []byte("hello"))
	})
}

// TestWindowGrowth checks that the window doubles after a lap of less than 1.5
// round trips, up to maxWindow, and not after a longer one. A lap is the time
// in which Read gives back one full window. A lap that is shorter than the
// round trip that the ping measured replaces it.
func TestWindowGrowth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		// The first reply sets the round trip to 100 ms.
		time.Sleep(100 * time.Millisecond)
		p.write(pingReply(0))
		st := openStream(t, s, p, 1)

		room := fullWindow
		for i, lap := range []struct {
			time time.Duration
			room int
			rtt  time.Duration
		}{
			// The first lap has no start, so the window does not grow.
			{100 * time.Millisecond, fullWindow, 100 * time.Millisecond},
			{149 * time.Millisecond, 2 * fullWindow, 100 * time.Millisecond},
			{150 * time.Millisecond, 2 * fullWindow, 100 * time.Millisecond},
			{60 * time.Millisecond, maxWindow, 60 * time.Millisecond},
			{89 * time.Millisecond, maxWindow, 60 * time.Millisecond},
		} {
			time.Sleep(lap.time)
			b := pattern(uint32(i), room)
			p.writeData(1, b)
			r := startReadFull(st, room, 32*1024)
			var frames []header
			for range room / minUpdate {
				frames = append(frames, p.read())
			}
			if got := await(t, "Read", r); !bytes.Equal(got, b) {
				t.Fatal("Read returned bytes that are not the bytes that the peer wrote")
			}
			room = granted(t, frames, 1)
			if room != lap.room {
				t.Fatalf("the peer can send %d bytes after lap %d of %v, want %d", room, i+1, lap.time, lap.room)
			}
			if got := time.Duration(s.rtt.Load()); got != lap.rtt {
				t.Fatalf("the round trip is %v after lap %d of %v, want %v", got, i+1, lap.time, lap.rtt)
			}
		}

		// The peer can send what the updates gave, and not one byte more.
		p.writeData(1, pattern(1, room))
		p.sync()
		p.write(header{Type: typeData, StreamID: 1, Length: 1})
		p.expectClosed()
	})
}

// sessionPairs gives the two kinds of connection for tests with two sessions.
// A pipe has no buffer; TCP has one, so the two give different timing.
var sessionPairs = []struct {
	name string
	pair func(t *testing.T) (client, server *Session)
}{
	{"session over a pipe", func(t *testing.T) (*Session, *Session) {
		a, b := newConnPair(t)
		return Client(a), Server(b)
	}},
	{"session over TCP", func(t *testing.T) (*Session, *Session) {
		a, b := tcpPair(t)
		return Client(a), Server(b)
	}},
}

// readAll reads st up to io.EOF in a new goroutine.
func readAll(st *Stream) <-chan result[[]byte] {
	return start(func() ([]byte, error) { return io.ReadAll(st) })
}

// TestLargeTransfer sends much more than a window between two sessions.
func TestLargeTransfer(t *testing.T) {
	for _, c := range sessionPairs {
		t.Run(c.name, func(t *testing.T) {
			t.Run("4 MiB in one direction", func(t *testing.T) {
				client, server := c.pair(t)
				x, y := streamPair(t, client, server)

				b := pattern(1, 4*1024*1024)
				r := readAll(y)
				writeAll(t, x, b)
				closeWrite(t, x)
				if got := await(t, "Read up to io.EOF", r); !bytes.Equal(got, b) {
					t.Fatalf("the other session got %d bytes, want the %d bytes that Write sent", len(got), len(b))
				}
			})
			// Four streams, each with 2 MiB in each direction at the same
			// time.
			t.Run("many streams in the two directions", func(t *testing.T) {
				client, server := c.pair(t)

				const total = 2 * 1024 * 1024
				var calls []<-chan result[struct{}]
				for i := range uint32(4) {
					x, y := streamPair(t, client, server)
					for _, d := range []struct {
						from, to *Stream
						seed     uint32
					}{{x, y, 2 * i}, {y, x, 2*i + 1}} {
						b := pattern(d.seed, total)
						calls = append(calls, start(func() (struct{}, error) {
							if n, err := d.from.Write(b); err != nil {
								return struct{}{}, fmt.Errorf("Write returned (%d, %v)", n, err)
							}
							return struct{}{}, d.from.CloseWrite()
						}))
						calls = append(calls, start(func() (struct{}, error) {
							got, err := io.ReadAll(d.to)
							if err != nil {
								return struct{}{}, fmt.Errorf("Read: %v", err)
							}
							if !bytes.Equal(got, b) {
								return struct{}{}, fmt.Errorf("Read returned %d bytes that are not the %d bytes that Write sent", len(got), len(b))
							}
							return struct{}{}, nil
						}))
					}
				}
				for _, call := range calls {
					await(t, "the transfer", call)
				}
			})
		})
	}
}

// TestStalledStream checks that a stream whose reader does not read stops its
// own writer only. The other streams of the session continue.
func TestStalledStream(t *testing.T) {
	for _, c := range sessionPairs {
		t.Run(c.name, func(t *testing.T) {
			client, server := c.pair(t)
			idleC, idleS := streamPair(t, client, server)
			busyC, busyS := streamPair(t, client, server)

			// Nothing reads idleS, so this Write stops after one window.
			stalled := startWrite(idleC, pattern(1, 2*1024*1024))
			waiting(t, "Write on the stream that nothing reads", stalled)

			b := pattern(2, 2*1024*1024)
			r := readAll(busyS)
			writeAll(t, busyC, b)
			closeWrite(t, busyC)
			if got := await(t, "Read up to io.EOF", r); !bytes.Equal(got, b) {
				t.Fatalf("the other session got %d bytes, want the %d bytes that Write sent", len(got), len(b))
			}
			waiting(t, "Write on the stream that nothing reads", stalled)

			// The reader starts: the Write goes on to the end.
			b = pattern(1, 2*1024*1024)
			if got := readFull(t, idleS, len(b)); !bytes.Equal(got, b) {
				t.Fatal("the other session got bytes that are not the bytes that Write sent")
			}
			awaitWrite(t, stalled, b)
		})
	}
}

// TestStalledStreamClose checks that Close on the side that does not read
// makes the Write of the other side fail.
func TestStalledStreamClose(t *testing.T) {
	a, b := newConnPair(t)
	x, y := streamPair(t, Client(a), Server(b))

	stalled := startWrite(x, pattern(1, 2*1024*1024))
	waiting(t, "Write on the stream that nothing reads", stalled)
	closeStream(t, y)
	select {
	case r := <-stalled:
		if !errors.Is(r.err, ErrStreamReset) || r.v > fullWindow {
			t.Fatalf("Write returned (%d, %v), want %d bytes at most and the error %q", r.v, r.err, fullWindow, ErrStreamReset)
		}
	case <-time.After(wait):
		t.Fatalf("Write did not return within %v after the other side closed the stream", wait)
	}
}

// TestRelayLarge puts two relays and a session between an app and a target,
// as the tunnel does. The app sends 2 MiB and closes its write side, and the
// target answers with 4 MiB.
func TestRelayLarge(t *testing.T) {
	for _, c := range sessionPairs {
		t.Run(c.name, func(t *testing.T) {
			client, server := c.pair(t)
			x, y := streamPair(t, client, server)

			app, appSide := tcpPair(t)
			targetSide, target := tcpPair(t)
			deadline := time.Now().Add(5 * wait)
			app.SetDeadline(deadline)
			target.SetDeadline(deadline)

			run := func(p, q io.ReadWriteCloser) <-chan result[struct{}] {
				return start(func() (struct{}, error) { return struct{}{}, relay(p, q) })
			}
			near := run(appSide, x)
			far := run(y, targetSide)

			request, reply := pattern(1, 2*1024*1024), pattern(2, 4*1024*1024)
			sent := start(func() (struct{}, error) {
				if _, err := app.Write(request); err != nil {
					return struct{}{}, err
				}
				return struct{}{}, app.CloseWrite()
			})
			got, err := io.ReadAll(target)
			if err != nil {
				t.Fatalf("the target reads the request up to io.EOF: %v (got %d of %d bytes)", err, len(got), len(request))
			}
			if !bytes.Equal(got, request) {
				t.Fatalf("the target got %d bytes, want the %d bytes of the request", len(got), len(request))
			}
			await(t, "the app sends the request", sent)

			answered := start(func() (struct{}, error) {
				if _, err := target.Write(reply); err != nil {
					return struct{}{}, err
				}
				return struct{}{}, target.Close()
			})
			got, err = io.ReadAll(app)
			if err != nil {
				t.Fatalf("the app reads the reply up to io.EOF: %v (got %d of %d bytes)", err, len(got), len(reply))
			}
			if !bytes.Equal(got, reply) {
				t.Fatalf("the app got %d bytes, want the %d bytes of the reply", len(got), len(reply))
			}
			await(t, "the target sends the reply", answered)

			await(t, "relay on the side of the app", near)
			await(t, "relay on the side of the target", far)
		})
	}
}

package mux

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

// window is the window of a stream when it opens: the session can send that
// many bytes until the peer gives more. fullWindow is what the peer can send
// after the SYN or the ACK of the session. It can grow to maxWindow: see
// TestWindowGrowth.
const (
	window     = 256 * 1024
	fullWindow = 1024 * 1024
	maxWindow  = 4 * 1024 * 1024
)

// pattern returns n bytes that depend on seed, so that data of one stream is
// different from data of another.
func pattern(seed uint32, n int) []byte {
	b := make([]byte, n)
	x := seed*2654435761 + 1
	for i := range b {
		x = x*1664525 + 1013904223
		b[i] = byte(x >> 24)
	}
	return b
}

// writeFrame sends a frame header and its payload to the session.
func (p *peer) writeFrame(h header, payload []byte) {
	p.t.Helper()
	b := h.encode()
	p.writeBytes(append(b[:], payload...))
}

// writeData sends one data frame for stream id to the session.
func (p *peer) writeData(id uint32, payload []byte) {
	p.t.Helper()
	p.writeFrame(header{Type: typeData, StreamID: id, Length: uint32(len(payload))}, payload)
}

// readPayload returns the n bytes that follow a frame header.
func (p *peer) readPayload(n uint32) []byte {
	p.t.Helper()
	b := make([]byte, n)
	p.conn.SetReadDeadline(time.Now().Add(wait))
	if _, err := io.ReadFull(p.conn, b); err != nil {
		if errors.Is(err, os.ErrDeadlineExceeded) {
			p.t.Fatalf("the session sent a header with length %d, but not all of the payload within %v", n, wait)
		}
		p.t.Fatalf("read a payload from the session: %v", err)
	}
	return b
}

// readData returns the next n bytes that the session sends on stream id. The
// session can divide them into data frames as it likes.
func (p *peer) readData(id uint32, n int) []byte {
	p.t.Helper()
	var got []byte
	for len(got) < n {
		h := p.read()
		if h.Type != typeData || h.StreamID != id || h.Flags != 0 {
			p.t.Fatalf("the session sent %+v, want a data frame for stream %d without flags", h, id)
		}
		if h.Length == 0 || int(h.Length) > n-len(got) {
			p.t.Fatalf("the session sent a data frame with length %d, want 1 to %d", h.Length, n-len(got))
		}
		got = append(got, p.readPayload(h.Length)...)
	}
	return got
}

// openStream calls Open on s and checks that the peer sees stream id.
func openStream(t *testing.T, s *Session, p *peer, id uint32) *Stream {
	t.Helper()
	open := start(s.Open)
	if got, want := p.read(), sentSYN(id); got != want {
		t.Fatalf("Open sent %+v, want %+v", got, want)
	}
	return awaitStream(t, "Open", open)
}

// acceptStream makes the peer open stream id and calls Accept on s.
func acceptStream(t *testing.T, s *Session, p *peer, id uint32) *Stream {
	t.Helper()
	p.write(syn(id))
	accept := start(s.Accept)
	if got, want := p.read(), sentACK(id); got != want {
		t.Fatalf("Accept sent %+v, want %+v", got, want)
	}
	return awaitStream(t, "Accept", accept)
}

// startWrite calls st.Write(b) in a new goroutine.
func startWrite(st *Stream, b []byte) <-chan result[int] {
	return start(func() (int, error) { return st.Write(b) })
}

// awaitWrite fails the test if the Write that startWrite began does not
// return len(b) in time.
func awaitWrite(t *testing.T, w <-chan result[int], b []byte) {
	t.Helper()
	if n := await(t, "Write", w); n != len(b) {
		t.Fatalf("Write returned %d, want %d", n, len(b))
	}
}

// writeAll writes b to st. Use it only when something reads the connection at
// the same time, such as a second session.
func writeAll(t *testing.T, st *Stream, b []byte) {
	t.Helper()
	awaitWrite(t, startWrite(st, b), b)
}

// readFull reads exactly n bytes from st, with as many Read calls as that
// takes.
func readFull(t *testing.T, st *Stream, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	await(t, fmt.Sprintf("Read of %d bytes", n), start(func() (int, error) { return io.ReadFull(st, b) }))
	return b
}

// expectData fails the test if the next bytes from st are not want.
func expectData(t *testing.T, st *Stream, want []byte) {
	t.Helper()
	if got := readFull(t, st, len(want)); !bytes.Equal(got, want) {
		if len(want) <= 32 {
			t.Fatalf("Read returned %q, want %q", got, want)
		}
		t.Fatalf("Read returned %d bytes that are not the bytes that the peer wrote", len(got))
	}
}

// TestWrite checks that Write sends its bytes in data frames with the ID of
// the stream.
func TestWrite(t *testing.T) {
	t.Run("stream from Open", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		b := []byte("hello")
		w := startWrite(st, b)
		if got := p.readData(1, len(b)); !bytes.Equal(got, b) {
			t.Fatalf("the peer got %q, want %q", got, b)
		}
		awaitWrite(t, w, b)
	})
	t.Run("stream from Accept", func(t *testing.T) {
		conn, p := newPeer(t)
		st := acceptStream(t, Client(conn), p, 2)

		b := []byte("hello")
		w := startWrite(st, b)
		if got := p.readData(2, len(b)); !bytes.Equal(got, b) {
			t.Fatalf("the peer got %q, want %q", got, b)
		}
		awaitWrite(t, w, b)
	})
	t.Run("two writes", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		for _, part := range []string{"hel", "lo"} {
			b := []byte(part)
			w := startWrite(st, b)
			if got := p.readData(1, len(b)); !bytes.Equal(got, b) {
				t.Fatalf("the peer got %q, want %q", got, b)
			}
			awaitWrite(t, w, b)
		}
	})
	t.Run("200 KiB", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		b := pattern(1, 200*1024)
		w := startWrite(st, b)
		if got := p.readData(1, len(b)); !bytes.Equal(got, b) {
			t.Fatal("the peer got bytes that are not the bytes that Write sent")
		}
		awaitWrite(t, w, b)
	})
}

// TestWriteConcurrent writes to four streams at the same time. The peer must
// see whole frames: the header of a frame and then all of its payload, with
// nothing from another stream between them.
func TestWriteConcurrent(t *testing.T) {
	const total = 60_000
	conn, p := newPeer(t)
	s := Client(conn)

	ids := []uint32{1, 3, 5, 7}
	want := make(map[uint32][]byte)
	streams := make(map[uint32]*Stream)
	for _, id := range ids {
		streams[id] = openStream(t, s, p, id)
		want[id] = pattern(id, total)
	}
	var writes []<-chan result[int]
	for _, id := range ids {
		st := streams[id]
		writes = append(writes, start(func() (int, error) {
			b := want[id]
			for i := 0; len(b) > 0; i++ {
				n := min(len(b), i*37%2000+1)
				if _, err := st.Write(b[:n]); err != nil {
					return 0, err
				}
				b = b[n:]
			}
			return total, nil
		}))
	}

	got := make(map[uint32][]byte)
	for n := 0; n < total*len(ids); {
		h := p.read()
		if h.Type != typeData || h.Flags != 0 || want[h.StreamID] == nil {
			t.Fatalf("the session sent %+v, want a data frame for one of streams %v without flags", h, ids)
		}
		if h.Length == 0 || len(got[h.StreamID])+int(h.Length) > total {
			t.Fatalf("the session sent %+v, which is more data than was written to the stream", h)
		}
		got[h.StreamID] = append(got[h.StreamID], p.readPayload(h.Length)...)
		n += int(h.Length)
	}
	for _, id := range ids {
		if !bytes.Equal(got[id], want[id]) {
			t.Errorf("stream %d: the peer got bytes that are not the bytes that Write sent", id)
		}
	}
	for _, w := range writes {
		await(t, "Write", w)
	}
}

// TestRead checks that Read returns the bytes of the data frames for its
// stream, in order.
func TestRead(t *testing.T) {
	t.Run("stream from Open", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.writeData(1, []byte("hello"))
		expectData(t, st, []byte("hello"))
	})
	t.Run("stream from Accept", func(t *testing.T) {
		conn, p := newPeer(t)
		st := acceptStream(t, Client(conn), p, 2)

		p.writeData(2, []byte("hello"))
		expectData(t, st, []byte("hello"))
	})
	// Read waits when no data is there. When data arrives, it returns what is
	// there: it does not wait until p is full.
	t.Run("waits for data", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		buf := make([]byte, 100)
		r := start(func() (int, error) { return st.Read(buf) })
		select {
		case res := <-r:
			t.Fatalf("Read returned (%d, %v) before the peer sent data", res.v, res.err)
		case <-time.After(quiet):
		}

		p.writeData(1, []byte("hello"))
		n := await(t, "Read", r)
		if n < 1 || n > 5 || !bytes.Equal(buf[:n], []byte("hello")[:n]) {
			t.Fatalf("Read returned %d bytes %q, want the start of %q", n, buf[:max(n, 0)], "hello")
		}
	})
	// A Read with a small p takes part of the data. The next Read continues
	// from there.
	t.Run("buffer smaller than the data", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.writeData(1, []byte("hello"))
		var got []byte
		for len(got) < 5 {
			buf := make([]byte, 2)
			n := await(t, "Read", start(func() (int, error) { return st.Read(buf) }))
			if n < 1 || n > 2 {
				t.Fatalf("Read with a buffer of 2 bytes returned %d", n)
			}
			got = append(got, buf[:n]...)
		}
		if string(got) != "hello" {
			t.Fatalf("Read returned %q in total, want %q", got, "hello")
		}
	})
	t.Run("data in many frames", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		for _, part := range []string{"h", "el", "lo ", "world"} {
			p.writeData(1, []byte(part))
		}
		expectData(t, st, []byte("hello world"))
	})
	t.Run("two streams", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		one := openStream(t, s, p, 1)
		three := openStream(t, s, p, 3)

		p.writeData(3, []byte("for three"))
		p.writeData(1, []byte("for one"))
		expectData(t, one, []byte("for one"))
		expectData(t, three, []byte("for three"))
	})
	// The peer can send a full window in one frame. The session reads all of
	// it from the connection before anything calls Read.
	t.Run("a full window in one frame", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		b := pattern(1, fullWindow)
		p.writeData(1, b)
		// Read gives window back to the peer when it has taken enough, so
		// the peer must read while Read runs.
		got, _ := collect(p, "Read", start(func() ([]byte, error) {
			got := make([]byte, len(b))
			_, err := io.ReadFull(st, got)
			return got, err
		}))
		if !bytes.Equal(got, b) {
			t.Fatal("Read returned bytes that are not the bytes that the peer wrote")
		}
	})
}

// TestDataFrames checks data frames that are not the usual case.
func TestDataFrames(t *testing.T) {
	// The specification allows SYN on a data frame that has a payload.
	t.Run("SYN with data", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		p.writeFrame(header{Type: typeData, Flags: flagSYN, StreamID: 2, Length: 5}, []byte("hello"))
		accept := start(s.Accept)
		p.expect(ackStream2)
		expectData(t, awaitStream(t, "Accept", accept), []byte("hello"))
	})
	// The peer does not wait for the ACK before it sends data.
	t.Run("data before Accept", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		p.write(syn(2))
		p.writeData(2, []byte("hello"))
		accept := start(s.Accept)
		p.expect(ackStream2)
		expectData(t, awaitStream(t, "Accept", accept), []byte("hello"))
	})
	// A window update has no payload, even though its length is not 0.
	t.Run("window update before data", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.writeBytes([]byte{0, 1, 0, 0, 0, 0, 0, 1, 0, 0x02, 0xff, 0xdc})
		p.writeData(1, []byte("hello"))
		expectData(t, st, []byte("hello"))
	})
	// The session reads the payload of a data frame for a stream that it does
	// not know, and ignores it. The next frame starts after that payload.
	t.Run("data for an unknown stream", func(t *testing.T) {
		conn, p := newPeer(t)
		st := openStream(t, Client(conn), p, 1)

		p.writeData(98, []byte("junk!"))
		p.writeData(1, []byte("hello"))
		expectData(t, st, []byte("hello"))
	})
	// The header decides which stream gets the payload. If the session does
	// not know the stream when the header arrives, it ignores the payload,
	// also when Open starts a stream with that ID before the payload arrives.
	t.Run("data for a stream that Open starts later", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)

		// The connection has no buffer, so this write returns when the
		// session reads the first byte of the payload. At that time the
		// session has the header and waits for the other 4 bytes.
		h := header{Type: typeData, StreamID: 1, Length: 5}.encode()
		p.writeBytes(append(h[:], 'j'))
		st := openStream(t, s, p, 1)
		p.writeBytes([]byte("unk!"))
		p.writeData(1, []byte("hello"))
		expectData(t, st, []byte("hello"))
	})
}

// TestDataProtocolError checks that the session closes the connection when
// the peer breaks the protocol with a frame that opens no stream.
func TestDataProtocolError(t *testing.T) {
	cases := []struct {
		name  string
		bytes [headerSize]byte
	}{
		// Stream ID 0 means the session. Only ping and go away use it.
		{"data for stream 0", [headerSize]byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}},
		{"window update for stream 0", [headerSize]byte{0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 10}},
		// The peer sends only the header. A session that waits for the payload,
		// or that allocates memory for it first, does not pass.
		{"data frame of one byte more than the window", [headerSize]byte{0, 0, 0, 0, 0, 0, 0, 1, 0, 0x10, 0, 0x01}},
		{"data frame of 4 GiB", [headerSize]byte{0, 0, 0, 0, 0, 0, 0, 1, 0xff, 0xff, 0xff, 0xff}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			conn, p := newPeer(t)
			openStream(t, Client(conn), p, 1)

			p.writeBytes(c.bytes[:])
			p.expectClosed()
		})
	}
}

// streamPair opens a stream from one session and accepts it on the other.
func streamPair(t *testing.T, from, to *Session) (opened, accepted *Stream) {
	t.Helper()
	open, accept := start(from.Open), start(to.Accept)
	return awaitStream(t, "Open", open), awaitStream(t, "Accept", accept)
}

// TestEcho sends data in both directions on streams between two sessions.
func TestEcho(t *testing.T) {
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
			writeAll(t, x, []byte("ping"))
			expectData(t, y, []byte("ping"))
			writeAll(t, y, []byte("pong"))
			expectData(t, x, []byte("pong"))
		})
	}
}

// TestNoAllocation checks that a message and its reply on an open stream
// allocate no memory. A session that allocates for each frame is slower, and
// no other test fails because of that.
func TestNoAllocation(t *testing.T) {
	a, b := newConnPair(t)
	x, y := streamPair(t, Client(a), Server(b))
	go io.Copy(y, y)

	msg := make([]byte, 1024)
	allocs := testing.AllocsPerRun(500, func() {
		if _, err := x.Write(msg); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(x, msg); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Errorf("a message and its reply allocate memory %v times, want 0", allocs)
	}
}

// TestWriteTurns checks that two streams that send much data take turns. If
// one stream can send many frames before the other, a small message waits for
// all of them.
func TestWriteTurns(t *testing.T) {
	const frames = 300
	conn, p := newPeer(t)
	s := Client(conn)
	x, y := openStream(t, s, p, 1), openStream(t, s, p, 3)
	p.write(update(1, frames*frameMax))
	p.write(update(3, frames*frameMax))
	p.sync()
	b := make([]byte, frames*frameMax)
	writeX, writeY := startWrite(x, b), startWrite(y, b)
	// The peer reads nothing yet, so the two calls wait for the connection.
	waiting(t, "Write", writeX, writeY)

	left := map[uint32]int{1: frames, 3: frames}
	// next reads one frame and returns its stream ID.
	next := func() uint32 {
		h := p.read()
		p.readPayload(h.Length)
		left[h.StreamID]--
		return h.StreamID
	}
	total, turns, last := 0, 0, uint32(0)
	for left[1] > 0 && left[3] > 0 {
		id := next()
		total++
		if id != last {
			turns++
		}
		last = id
	}
	for left[1] > 0 || left[3] > 0 {
		next()
	}
	await(t, "Write on stream 1", writeX)
	await(t, "Write on stream 3", writeY)
	if turns < total/2 {
		t.Errorf("the stream changed %d times in %d frames, want %d or more", turns, total, total/2)
	}
}

// TestSmallFrameTurn checks that a small frame waits for one large frame at
// most. It also checks that small frames do not pass a large frame that waits
// for writeLock: if they did, a flow of small frames could stop it forever.
func TestSmallFrameTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		var streams []*Stream
		for id := uint32(1); id < 10; id += 2 {
			streams = append(streams, openStream(t, s, p, id))
		}
		// write sends one frame of n bytes on the next stream. It returns
		// when that Write and all the others wait.
		write := func(n int) {
			startWrite(streams[0], make([]byte, n))
			streams = streams[1:]
			synctest.Wait()
		}
		var got []uint32
		next := func() {
			h := p.read()
			p.readPayload(h.Length)
			got = append(got, h.Length)
			synctest.Wait()
		}

		write(frameMax)
		write(frameMax)
		write(frameMax)
		write(1024)
		next()
		// The frame of 1024 bytes is on the connection, and one large frame
		// waits behind it.
		write(1)
		for range 4 {
			next()
		}
		want := []uint32{frameMax, 1024, frameMax, 1, frameMax}
		if !slices.Equal(got, want) {
			t.Errorf("the session sent frames of %d bytes, want %d", got, want)
		}
	})
}

// TestStreamsConcurrent moves 100 KiB in each direction on eight streams at
// the same time. A session that stops reading while it writes, or while it
// waits for a lock that a writer holds, makes both sessions wait for each other
// forever.
func TestStreamsConcurrent(t *testing.T) {
	const total = 100 * 1024
	a, b := newConnPair(t)
	client, server := Client(a), Server(b)

	// send writes the pattern of seed to st in parts.
	send := func(st *Stream, seed uint32) func() (int, error) {
		return func() (int, error) {
			b := pattern(seed, total)
			for i := 0; len(b) > 0; i++ {
				n := min(len(b), i*53%5000+1)
				if _, err := st.Write(b[:n]); err != nil {
					return 0, err
				}
				b = b[n:]
			}
			return total, nil
		}
	}
	// receive reads total bytes from st and compares them with the pattern.
	receive := func(st *Stream, seed uint32) func() (int, error) {
		return func() (int, error) {
			got := make([]byte, total)
			if n, err := io.ReadFull(st, got); err != nil {
				return n, err
			}
			if !bytes.Equal(got, pattern(seed, total)) {
				return 0, fmt.Errorf("pattern %d: Read returned bytes that are not the bytes that the peer wrote", seed)
			}
			return total, nil
		}
	}

	var calls []<-chan result[int]
	for i := range uint32(8) {
		from, to := client, server
		if i%2 == 1 {
			from, to = server, client
		}
		x, y := streamPair(t, from, to)
		calls = append(calls,
			start(send(x, 2*i)), start(receive(y, 2*i)),
			start(send(y, 2*i+1)), start(receive(x, 2*i+1)))
	}
	for _, c := range calls {
		await(t, "a Read or Write", c)
	}
}

// TestUnreadStream checks that data that nothing reads on one stream does not
// stop another stream. The session takes the data of the first stream from the
// connection and keeps it until Read asks for it.
func TestUnreadStream(t *testing.T) {
	a, b := newConnPair(t)
	client, server := Client(a), Server(b)

	idleC, idleS := streamPair(t, client, server)
	busyC, busyS := streamPair(t, client, server)

	// Many small frames: a session that waits for Read after the first one
	// does not take the rest.
	big := pattern(7, 200*1024)
	for b := big; len(b) > 0; b = b[min(len(b), 4096):] {
		writeAll(t, idleC, b[:min(len(b), 4096)])
	}

	writeAll(t, busyC, []byte("ping"))
	expectData(t, busyS, []byte("ping"))
	writeAll(t, busyS, []byte("pong"))
	expectData(t, busyC, []byte("pong"))

	expectData(t, idleS, big)
}

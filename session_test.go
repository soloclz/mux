package mux

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

// wait is how long a test waits for one call to return or for one frame to
// arrive.
const wait = 2 * time.Second

// quiet is how long a test listens to make sure that no frame arrives.
const quiet = 50 * time.Millisecond

// The frame headers that the session sends to open and to accept a stream, as
// hashicorp/yamux writes them with a window of 1 MiB, captured from the wire.
// The length is the window above 256 KiB.
var (
	synStream1 = [headerSize]byte{0, 1, 0, 1, 0, 0, 0, 1, 0, 0x0c, 0, 0}
	synStream2 = [headerSize]byte{0, 1, 0, 1, 0, 0, 0, 2, 0, 0x0c, 0, 0}
	ackStream1 = [headerSize]byte{0, 1, 0, 2, 0, 0, 0, 1, 0, 0x0c, 0, 0}
	ackStream2 = [headerSize]byte{0, 1, 0, 2, 0, 0, 0, 2, 0, 0x0c, 0, 0}
)

// syn returns the header with which the peer opens stream id.
func syn(id uint32) header {
	return header{Type: typeWindowUpdate, Flags: flagSYN, StreamID: id}
}

// ack returns the header with which the peer accepts stream id.
func ack(id uint32) header {
	return header{Type: typeWindowUpdate, Flags: flagACK, StreamID: id}
}

// sentSYN returns the header with which the session opens stream id.
func sentSYN(id uint32) header {
	return header{Type: typeWindowUpdate, Flags: flagSYN, StreamID: id, Length: fullWindow - window}
}

// sentACK returns the header with which the session accepts stream id.
func sentACK(id uint32) header {
	return header{Type: typeWindowUpdate, Flags: flagACK, StreamID: id, Length: fullWindow - window}
}

// exclusiveConn records two things that an io.ReadWriteCloser does not
// promise to be safe, so a session must not do them: a Write that starts
// while another Write is in progress, and a second Close. The documentation
// of io.Closer says that the behavior of Close after the first call is
// undefined.
type exclusiveConn struct {
	net.Conn
	writing atomic.Int32
	overlap atomic.Bool
	closes  atomic.Int32
	// closed is true when Close has started. lateWrites is the number of
	// calls to Write that started after that. A Write that starts at the
	// same time as Close can be one of them, so only a test in which no
	// Write starts at that time looks at lateWrites.
	closed     atomic.Bool
	lateWrites atomic.Int32
}

func (c *exclusiveConn) Close() error {
	c.closes.Add(1)
	c.closed.Store(true)
	return c.Conn.Close()
}

// check fails the test if the session broke one of the two rules. The test
// calls it when it finishes.
func (c *exclusiveConn) check(t *testing.T) {
	if c.overlap.Load() {
		t.Error("the session called Write on the connection from two goroutines at the same time")
	}
	if n := c.closes.Load(); n > 1 {
		t.Errorf("the session called Close on the connection %d times, want 1 at most", n)
	}
}

func (c *exclusiveConn) Write(p []byte) (int, error) {
	if c.closed.Load() {
		c.lateWrites.Add(1)
	}
	if c.writing.Add(1) > 1 {
		c.overlap.Store(true)
	}
	defer c.writing.Add(-1)
	return c.Conn.Write(p)
}

// newConnPair returns the two ends of an in-memory connection, each for one
// session. A write on one end returns only when the other end has read the
// bytes. The test closes both ends when it finishes, and fails if a session
// called Write on its end from two goroutines at the same time or called
// Close on it more than one time.
func newConnPair(t *testing.T) (a, b io.ReadWriteCloser) {
	t.Helper()
	x, y := net.Pipe()
	ca, cb := &exclusiveConn{Conn: x}, &exclusiveConn{Conn: y}
	t.Cleanup(func() {
		x.Close()
		y.Close()
		ca.check(t)
		cb.check(t)
	})
	return ca, cb
}

// peer is the far end of a connection, driven by the test frame by frame in
// place of a second session.
type peer struct {
	t    *testing.T
	conn net.Conn
}

// newPeer returns a connection for the session under test and the peer at its
// far end.
func newPeer(t *testing.T) (io.ReadWriteCloser, *peer) {
	t.Helper()
	x, y := net.Pipe()
	c := &exclusiveConn{Conn: x}
	t.Cleanup(func() {
		x.Close()
		y.Close()
		c.check(t)
	})
	return c, &peer{t: t, conn: y}
}

// writeBytes sends b to the session. It fails the test if the session does not
// read all of b in time.
func (p *peer) writeBytes(b []byte) {
	p.t.Helper()
	p.conn.SetWriteDeadline(time.Now().Add(wait))
	if _, err := p.conn.Write(b); err != nil {
		// Print the header and the start of the payload, not all of a large frame.
		shown, more := b, ""
		if len(b) > 32 {
			shown, more = b[:32], fmt.Sprintf(" ... (%d bytes)", len(b))
		}
		if errors.Is(err, os.ErrDeadlineExceeded) {
			p.t.Fatalf("the session did not read frame % x%s within %v", shown, more, wait)
		}
		p.t.Fatalf("the session closed the connection before it read frame % x%s: %v", shown, more, err)
	}
}

// write sends one frame header to the session.
func (p *peer) write(h header) {
	p.t.Helper()
	b := h.encode()
	p.writeBytes(b[:])
}

// readBytes returns the next frame header that the session sends.
func (p *peer) readBytes() [headerSize]byte {
	p.t.Helper()
	var b [headerSize]byte
	p.conn.SetReadDeadline(time.Now().Add(wait))
	if _, err := io.ReadFull(p.conn, b[:]); err != nil {
		if errors.Is(err, os.ErrDeadlineExceeded) {
			p.t.Fatalf("the session sent no frame within %v", wait)
		}
		p.t.Fatalf("read a frame from the session: %v", err)
	}
	return b
}

// read returns the next frame header that the session sends, decoded.
func (p *peer) read() header {
	p.t.Helper()
	b := p.readBytes()
	h, err := decodeHeader(b)
	if err != nil {
		p.t.Fatalf("the session sent frame % x: %v", b, err)
	}
	return h
}

// expect fails the test if the next frame header from the session is not want.
func (p *peer) expect(want [headerSize]byte) {
	p.t.Helper()
	if got := p.readBytes(); got != want {
		p.t.Fatalf("the session sent a wrong frame\n got  % x\n want % x", got, want)
	}
}

// expectQuiet fails the test if the session sends anything in the next moment.
func (p *peer) expectQuiet(why string) {
	p.t.Helper()
	p.conn.SetReadDeadline(time.Now().Add(quiet))
	var b [headerSize]byte
	n, err := io.ReadFull(p.conn, b[:])
	if errors.Is(err, os.ErrDeadlineExceeded) && n == 0 {
		return
	}
	p.t.Fatalf("%s: the session sent % x (err: %v)", why, b[:n], err)
}

// expectClosed fails the test if the session does not close the connection in
// time. It skips frames that the session sends before it closes.
func (p *peer) expectClosed() {
	p.t.Helper()
	p.conn.SetReadDeadline(time.Now().Add(wait))
	_, err := io.Copy(io.Discard, p.conn)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		p.t.Fatalf("the session did not close the connection within %v", wait)
	}
}

// result is what a call that start began returned.
type result[T any] struct {
	v   T
	err error
}

// start calls f in a new goroutine, so the test can go on while f waits.
func start[T any](f func() (T, error)) <-chan result[T] {
	ch := make(chan result[T], 1)
	go func() {
		v, err := f()
		ch <- result[T]{v, err}
	}()
	return ch
}

// await returns what a call that start began returned. It fails the test if
// the call does not return in time or returns an error.
func await[T any](t *testing.T, what string, ch <-chan result[T]) T {
	t.Helper()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatalf("%s: %v", what, r.err)
		}
		return r.v
	case <-time.After(wait):
		t.Fatalf("%s did not return within %v", what, wait)
		panic("unreachable")
	}
}

// awaitStream is await for Open and Accept. It also fails the test on a nil
// stream.
func awaitStream(t *testing.T, what string, ch <-chan result[*Stream]) *Stream {
	t.Helper()
	st := await(t, what, ch)
	if st == nil {
		t.Fatalf("%s returned a nil stream and a nil error", what)
	}
	return st
}

// roles holds the two constructors and the stream IDs that each side uses.
var roles = []struct {
	name    string
	new     func(io.ReadWriteCloser) *Session
	ownID   uint32 // the first stream ID that this side opens
	peerID  uint32 // the first stream ID that the peer opens
	ownSYN  [headerSize]byte
	peerACK [headerSize]byte
}{
	{"client", Client, 1, 2, synStream1, ackStream2},
	{"server", Server, 2, 1, synStream2, ackStream1},
}

// TestOpen checks the frame that Open sends: a window update with SYN. The
// client uses odd stream IDs and the server even ones. The peer in this test
// never accepts the streams, and Open must return anyway.
func TestOpen(t *testing.T) {
	for _, r := range roles {
		t.Run(r.name, func(t *testing.T) {
			conn, p := newPeer(t)
			s := r.new(conn)

			open := start(s.Open)
			p.expect(r.ownSYN)
			awaitStream(t, "Open", open)

			for i := range uint32(3) {
				open := start(s.Open)
				if got, want := p.read(), sentSYN(r.ownID+2+2*i); got != want {
					t.Fatalf("Open sent %+v, want %+v", got, want)
				}
				awaitStream(t, "Open", open)
			}
		})
	}
}

// TestOpenConcurrent checks that Open can be called from many goroutines: each
// stream gets its own ID and no ID is skipped.
func TestOpenConcurrent(t *testing.T) {
	const n = 32
	conn, p := newPeer(t)
	s := Client(conn)

	var opens []<-chan result[*Stream]
	for range n {
		opens = append(opens, start(s.Open))
	}
	var got, want []uint32
	for i := range uint32(n) {
		h := p.read()
		if h != sentSYN(h.StreamID) {
			t.Fatalf("Open sent %+v, want %+v", h, sentSYN(h.StreamID))
		}
		got = append(got, h.StreamID)
		want = append(want, 1+2*i)
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("stream IDs\n got  %v\n want %v", got, want)
	}
	for _, open := range opens {
		awaitStream(t, "Open", open)
	}
}

// TestOpenWriteError checks that Open returns the error when it cannot write
// the frame, and that the session is still usable for the next call: a second
// Open must return too, not wait forever.
func TestOpenWriteError(t *testing.T) {
	conn, p := newPeer(t)
	s := Client(conn)
	p.conn.Close()

	for i := range 2 {
		select {
		case r := <-start(s.Open):
			if r.err == nil {
				t.Errorf("Open number %d on a closed connection returned no error", i+1)
			}
		case <-time.After(wait):
			t.Fatalf("Open number %d on a closed connection did not return within %v", i+1, wait)
		}
	}
}

// TestAccept checks that Accept returns a stream that the peer opened and
// sends the frame that accepts it: a window update with ACK. The session sends
// that frame when Accept takes the stream, not when the SYN arrives.
func TestAccept(t *testing.T) {
	for _, r := range roles {
		t.Run(r.name, func(t *testing.T) {
			conn, p := newPeer(t)
			s := r.new(conn)

			p.write(syn(r.peerID))
			p.expectQuiet("before Accept")

			accept := start(s.Accept)
			p.expect(r.peerACK)
			awaitStream(t, "Accept", accept)
		})
	}
}

// TestAcceptSYNOnData checks a stream that the peer opens with a data frame.
// The specification allows SYN on a data frame or on a window update.
func TestAcceptSYNOnData(t *testing.T) {
	conn, p := newPeer(t)
	s := Client(conn)

	p.write(header{Type: typeData, Flags: flagSYN, StreamID: 2})

	accept := start(s.Accept)
	p.expect(ackStream2)
	awaitStream(t, "Accept", accept)
}

// TestAcceptSYNWithWindow checks a stream that the peer opens with a window
// update whose length is not 0. The peer does that to offer a larger window.
// The length is not the size of a payload: the next frame follows at once.
func TestAcceptSYNWithWindow(t *testing.T) {
	conn, p := newPeer(t)
	s := Client(conn)

	p.writeBytes([]byte{0, 1, 0, 1, 0, 0, 0, 2, 0, 0x10, 0, 0})
	accept := start(s.Accept)
	p.expect(ackStream2)
	awaitStream(t, "Accept", accept)

	p.write(syn(4))
	accept = start(s.Accept)
	if got, want := p.read(), sentACK(4); got != want {
		t.Fatalf("Accept sent %+v, want %+v", got, want)
	}
	awaitStream(t, "Accept", accept)
}

// TestAcceptQueue checks that streams opened before Accept is called are kept,
// and that Accept returns them in the order in which they arrived. The session
// must keep reading frames while nothing calls Accept.
func TestAcceptQueue(t *testing.T) {
	const n = 8
	conn, p := newPeer(t)
	s := Client(conn)

	for i := range uint32(n) {
		p.write(syn(2 + 2*i))
	}
	for i := range uint32(n) {
		accept := start(s.Accept)
		if got, want := p.read(), sentACK(2+2*i); got != want {
			t.Fatalf("Accept number %d sent %+v, want %+v", i+1, got, want)
		}
		awaitStream(t, "Accept", accept)
	}
}

// TestOpenWhileAcceptWaits checks that an Accept that waits for a stream does
// not stop Open on the same session. A server usually has one goroutine that
// waits in Accept all the time.
func TestOpenWhileAcceptWaits(t *testing.T) {
	conn, p := newPeer(t)
	s := Client(conn)

	accept := start(s.Accept)
	time.Sleep(quiet) // Let Accept start to wait.

	open := start(s.Open)
	p.expect(synStream1)
	awaitStream(t, "Open while Accept waits", open)

	p.write(syn(2))
	p.expect(ackStream2)
	awaitStream(t, "Accept", accept)
}

// TestOtherFrames checks that the session reads past frames that open no
// stream. None of them has a payload, even when Length is not 0: only a data
// frame has one. After each frame the peer opens a stream, which the session
// sees only if it is still at a frame boundary.
func TestOtherFrames(t *testing.T) {
	frames := []struct {
		name  string
		bytes [headerSize]byte
	}{
		{"accept of stream 1", ackStream1},
		// The peer lets this side send 196572 more bytes on stream 1.
		{"window update", [headerSize]byte{0, 1, 0, 0, 0, 0, 0, 1, 0, 0x02, 0xff, 0xdc}},
		// The session sends no ping, so it ignores a reply. TestPing has the
		// ping that asks for a reply.
		{"ping reply", [headerSize]byte{0, 2, 0, 2, 0, 0, 0, 0, 0x12, 0x34, 0x56, 0x78}},
	}
	for _, f := range frames {
		t.Run(f.name, func(t *testing.T) {
			conn, p := newPeer(t)
			s := Client(conn)

			open := start(s.Open)
			p.expect(synStream1)
			awaitStream(t, "Open", open)

			p.writeBytes(f.bytes[:])
			p.write(syn(2))

			accept := start(s.Accept)
			p.expect(ackStream2)
			awaitStream(t, "Accept", accept)
		})
	}
}

// TestProtocolError checks that the session closes the connection when the
// peer breaks the protocol.
func TestProtocolError(t *testing.T) {
	cases := []struct {
		name   string
		new    func(io.ReadWriteCloser) *Session
		frames [][headerSize]byte
	}{
		{"version 1", Client, [][headerSize]byte{{1, 1, 0, 1, 0, 0, 0, 2, 0, 0, 0, 0}}},
		{"type 4", Client, [][headerSize]byte{{0, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}}},
		// Stream ID 0 means the session.
		{"open stream 0", Client, [][headerSize]byte{syn(0).encode()}},
		// Odd IDs belong to the client, even IDs to the server.
		{"odd stream ID from a server", Client, [][headerSize]byte{syn(3).encode()}},
		{"even stream ID from a client", Server, [][headerSize]byte{syn(2).encode()}},
		{"stream opened twice", Client, [][headerSize]byte{syn(2).encode(), syn(2).encode()}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			conn, p := newPeer(t)
			c.new(conn)

			for _, f := range c.frames {
				p.writeBytes(f[:])
			}
			p.expectClosed()
		})
	}
}

// TestPeerCloses checks that the session closes its end of the connection when
// the peer closes the connection.
func TestPeerCloses(t *testing.T) {
	x, y := net.Pipe()
	conn := &closeRecorder{Conn: x, closed: make(chan struct{})}
	t.Cleanup(func() { x.Close() })
	Client(conn)

	y.Close()
	select {
	case <-conn.closed:
	case <-time.After(wait):
		t.Fatalf("the session did not close its connection within %v", wait)
	}
}

// closeRecorder closes the closed channel on the first Close.
type closeRecorder struct {
	net.Conn
	done   atomic.Bool
	closed chan struct{}
}

func (c *closeRecorder) Close() error {
	if c.done.CompareAndSwap(false, true) {
		close(c.closed)
	}
	return c.Conn.Close()
}

// TestOpenAccept connects a client session to a server session and opens
// streams in both directions.
func TestOpenAccept(t *testing.T) {
	a, b := newConnPair(t)
	client, server := Client(a), Server(b)

	for range 3 {
		open, accept := start(client.Open), start(server.Accept)
		awaitStream(t, "client Open", open)
		awaitStream(t, "server Accept", accept)
	}
	for range 3 {
		open, accept := start(server.Open), start(client.Accept)
		awaitStream(t, "server Open", open)
		awaitStream(t, "client Accept", accept)
	}
}

// TestOpenAcceptConcurrent opens streams from both sessions at the same time.
// On this connection a write returns only when the other session has read it,
// so a session that stops reading while it writes, or while it waits for a
// lock that a writer holds, makes both sessions wait for each other forever.
func TestOpenAcceptConcurrent(t *testing.T) {
	const n = 32
	a, b := newConnPair(t)
	client, server := Client(a), Server(b)

	var opens, accepts []<-chan result[*Stream]
	for range n {
		opens = append(opens, start(client.Open), start(server.Open))
	}
	for _, open := range opens {
		awaitStream(t, "Open", open)
	}
	for range n {
		accepts = append(accepts, start(client.Accept), start(server.Accept))
	}
	for _, accept := range accepts {
		awaitStream(t, "Accept", accept)
	}
}

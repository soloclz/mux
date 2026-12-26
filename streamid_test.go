package mux

import (
	"io"
	"math"
	"sync"
	"testing"
	"time"
)

// A stream ID has 32 bits, and a session uses each ID one time only. When
// the IDs run out, Open returns ErrStreamsExhausted. The program can then
// make a new session, and the streams of this one continue.

// setNextStreamID makes id the ID of the next stream from Open. Without it a
// test would have to open two billion streams.
func setNextStreamID(s *Session, id uint32) {
	s.streamsLock.Lock()
	defer s.streamsLock.Unlock()
	s.nextStreamID = id
}

// acceptAll makes the peer accept each stream that the session opens, until
// the connection closes. It returns a function that returns the IDs of the
// streams, in the order in which they arrived.
func (p *peer) acceptAll() func() []uint32 {
	var mu sync.Mutex
	var ids []uint32
	p.conn.SetDeadline(time.Time{})
	go func() {
		for {
			var b [headerSize]byte
			if _, err := io.ReadFull(p.conn, b[:]); err != nil {
				return
			}
			h, err := decodeHeader(b)
			if err != nil || h != sentSYN(h.StreamID) {
				p.t.Errorf("the session sent % x (err: %v), want only frames that open a stream", b, err)
				return
			}
			mu.Lock()
			ids = append(ids, h.StreamID)
			mu.Unlock()
			b = ack(h.StreamID).encode()
			if _, err := p.conn.Write(b[:]); err != nil {
				return
			}
		}
	}()
	return func() []uint32 {
		mu.Lock()
		defer mu.Unlock()
		return append([]uint32(nil), ids...)
	}
}

// TestStreamsExhausted checks what Open does with the last stream IDs. The
// session can leave the very last ID unused, so of the four IDs that are left
// in this test it must use three or four.
func TestStreamsExhausted(t *testing.T) {
	firsts := map[string]uint32{
		"client": math.MaxUint32 - 6, // odd
		"server": math.MaxUint32 - 7, // even
	}
	for _, r := range roles {
		first := firsts[r.name]
		// exhaust returns a session that has used its last ID, and the
		// streams of the last IDs.
		exhaust := func(t *testing.T) (*Session, *peer, func() []uint32, []*Stream) {
			t.Helper()
			conn, p := newPeer(t)
			s := r.new(conn)
			setNextStreamID(s, first)
			ids := p.acceptAll()

			var streams []*Stream
			for range 3 {
				streams = append(streams, awaitStream(t, "Open", start(s.Open)))
			}
			select {
			case o := <-start(s.Open):
				if o.err == nil {
					streams = append(streams, o.v)
				}
			case <-time.After(wait):
				t.Fatalf("Open for the last stream ID did not return within %v", wait)
			}
			return s, p, ids, streams
		}

		t.Run(r.name, func(t *testing.T) {
			s, _, ids, streams := exhaust(t)
			// More calls than the number of streams that can be without an
			// answer: a call that fails must not count as such a stream.
			for range acceptBacklog + 10 {
				expectErr(t, "Open after the last stream ID", start(s.Open), ErrStreamsExhausted)
			}
			// The peer notes an ID a moment after Open has returned.
			got := ids()
			for limit := time.Now().Add(wait); len(got) < len(streams) && time.Now().Before(limit); got = ids() {
				time.Sleep(time.Millisecond)
			}
			if len(got) != len(streams) {
				t.Fatalf("the session sent the stream IDs %d, want %d IDs", got, len(streams))
			}
			for i, id := range got {
				if want := first + 2*uint32(i); id != want {
					t.Fatalf("the session sent the stream IDs %d, want IDs that go up in steps of two from %d", got, first)
				}
			}
		})
		t.Run(r.name+", the session continues", func(t *testing.T) {
			s, p, _, streams := exhaust(t)
			expectErr(t, "Open after the last stream ID", start(s.Open), ErrStreamsExhausted)

			st := streams[len(streams)-1]
			p.writeData(st.id, []byte("hello"))
			expectData(t, st, []byte("hello"))
		})
		t.Run(r.name+", end of the session", func(t *testing.T) {
			s, _, _, _ := exhaust(t)
			closeSession(t, s)
			expectErr(t, "Open after the end", start(s.Open), ErrSessionClosed)
		})
	}

	// An Open that fails gives back its own place only. A stream that the
	// peer has not answered keeps its place until the answer arrives.
	t.Run("answer after Open failed", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		st := openStream(t, s, p, 1)
		setNextStreamID(s, firsts["client"])
		p.conn.SetReadDeadline(time.Time{})
		go io.Copy(io.Discard, p.conn)

		for range 3 {
			awaitStream(t, "Open", start(s.Open))
		}
		// This one can use the very last ID or fail.
		select {
		case <-start(s.Open):
		case <-time.After(wait):
			t.Fatalf("Open for the last stream ID did not return within %v", wait)
		}
		for range 10 {
			expectErr(t, "Open after the last stream ID", start(s.Open), ErrStreamsExhausted)
		}

		p.write(ack(1))
		p.writeData(1, []byte("hello"))
		expectData(t, st, []byte("hello"))
	})
	// The Opens wait because 256 streams have no answer, and IDs are left at
	// that time. The first Opens that continue use them up.
	t.Run("Opens that wait", func(t *testing.T) {
		conn, p := newPeer(t)
		s := Client(conn)
		fillOpen(t, s, p)
		setNextStreamID(s, firsts["client"])

		var opens []<-chan result[*Stream]
		for range 20 {
			opens = append(opens, start(s.Open))
		}
		waiting(t, "Open with 256 streams that have no answer", opens...)

		// Five answers let all the Opens continue: an Open that fails must
		// let the next one continue.
		p.conn.SetReadDeadline(time.Time{})
		go io.Copy(io.Discard, p.conn)
		for i := range uint32(5) {
			p.write(ack(1 + 2*i))
		}
		opened := 0
		for _, open := range opens {
			select {
			case o := <-open:
				if o.err == nil {
					opened++
				} else if o.err != ErrStreamsExhausted {
					t.Fatalf("Open returned the error %v, want %v", o.err, ErrStreamsExhausted)
				}
			case <-time.After(wait):
				t.Fatalf("Open that waits did not return within %v", wait)
			}
		}
		if opened != 3 && opened != 4 {
			t.Fatalf("%d calls of Open returned a stream, want 3 or 4", opened)
		}
	})
}

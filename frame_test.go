package mux

import (
	"bytes"
	"errors"
	"slices"
	"testing"
)

// frames holds frame headers as hashicorp/yamux and libp2p/go-yamux write them,
// captured from the wire, and one with a different value in each byte.
var frames = []struct {
	name  string
	bytes [headerSize]byte
	h     header
}{
	{"open stream 1", [headerSize]byte{0, 1, 0, 1, 0, 0, 0, 1, 0, 0, 0, 0},
		header{Type: typeWindowUpdate, Flags: flagSYN, StreamID: 1}},
	{"accept stream 1", [headerSize]byte{0, 1, 0, 2, 0, 0, 0, 1, 0, 0, 0, 0},
		header{Type: typeWindowUpdate, Flags: flagACK, StreamID: 1}},
	{"5 bytes of data", [headerSize]byte{0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 5},
		header{Type: typeData, StreamID: 1, Length: 5}},
	{"200 KiB of data", [headerSize]byte{0, 0, 0, 0, 0, 0, 0, 1, 0, 0x03, 0x20, 0},
		header{Type: typeData, StreamID: 1, Length: 204800}},
	{"window update", [headerSize]byte{0, 1, 0, 0, 0, 0, 0, 1, 0, 0x02, 0xff, 0xdc},
		header{Type: typeWindowUpdate, StreamID: 1, Length: 196572}},
	{"end of writes", [headerSize]byte{0, 1, 0, 4, 0, 0, 0, 1, 0, 0, 0, 0},
		header{Type: typeWindowUpdate, Flags: flagFIN, StreamID: 1}},
	{"reset stream 3", [headerSize]byte{0, 1, 0, 8, 0, 0, 0, 3, 0, 0, 0, 0},
		header{Type: typeWindowUpdate, Flags: flagRST, StreamID: 3}},
	{"ping", [headerSize]byte{0, 2, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0},
		header{Type: typePing, Flags: flagSYN}},
	{"ping reply", [headerSize]byte{0, 2, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0},
		header{Type: typePing, Flags: flagACK}},
	{"go away", [headerSize]byte{0, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
		header{Type: typeGoAway}},
	{"first data with end of writes", [headerSize]byte{0, 0, 0, 5, 0, 0, 0, 7, 0, 0, 0, 9},
		header{Type: typeData, Flags: flagSYN | flagFIN, StreamID: 7, Length: 9}},
	// A wrong byte order or a wrong field offset changes this one.
	{"a different value in each byte", [headerSize]byte{0, 0, 0xa1, 0xa2, 0xb1, 0xb2, 0xb3, 0xb4, 0xc1, 0xc2, 0xc3, 0xc4},
		header{Type: typeData, Flags: 0xa1a2, StreamID: 0xb1b2b3b4, Length: 0xc1c2c3c4}},
}

// TestConstants checks the values that the yamux specification gives.
func TestConstants(t *testing.T) {
	if headerSize != 12 {
		t.Errorf("headerSize = %d, want 12", headerSize)
	}
	types := []struct {
		name      string
		got, want uint8
	}{
		{"typeData", uint8(typeData), 0},
		{"typeWindowUpdate", uint8(typeWindowUpdate), 1},
		{"typePing", uint8(typePing), 2},
		{"typeGoAway", uint8(typeGoAway), 3},
	}
	for _, c := range types {
		if c.got != c.want {
			t.Errorf("%s = %d, want %d", c.name, c.got, c.want)
		}
	}
	flags := []struct {
		name      string
		got, want uint16
	}{
		{"flagSYN", uint16(flagSYN), 1},
		{"flagACK", uint16(flagACK), 2},
		{"flagFIN", uint16(flagFIN), 4},
		{"flagRST", uint16(flagRST), 8},
	}
	for _, c := range flags {
		if c.got != c.want {
			t.Errorf("%s = %d, want %d", c.name, c.got, c.want)
		}
	}
}

func TestHeaderEncode(t *testing.T) {
	for _, f := range frames {
		t.Run(f.name, func(t *testing.T) {
			if got := f.h.encode(); got != f.bytes {
				t.Errorf("encode of %+v\n got  % x\n want % x", f.h, got, f.bytes)
			}
		})
	}
}

func TestHeaderDecode(t *testing.T) {
	for _, f := range frames {
		t.Run(f.name, func(t *testing.T) {
			got, err := decodeHeader(f.bytes)
			if err != nil {
				t.Fatalf("decodeHeader(% x) error = %v", f.bytes, err)
			}
			if got != f.h {
				t.Errorf("decodeHeader(% x)\n got  %+v\n want %+v", f.bytes, got, f.h)
			}
		})
	}
}

// TestHeaderDecodeErrors checks that decodeHeader refuses what this package does
// not understand. The bytes come from the peer, so they can have all values.
func TestHeaderDecodeErrors(t *testing.T) {
	tests := []struct {
		name  string
		bytes [headerSize]byte
		want  error
	}{
		{"version 1", [headerSize]byte{1, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0}, errInvalidVersion},
		{"version 255", [headerSize]byte{255, 1, 0, 1, 0, 0, 0, 1, 0, 0, 0, 0}, errInvalidVersion},
		{"type 4", [headerSize]byte{0, 4, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0}, errInvalidType},
		{"type 255", [headerSize]byte{0, 255, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0}, errInvalidType},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := decodeHeader(tt.bytes)
			if !errors.Is(err, tt.want) {
				t.Errorf("decodeHeader(% x) error = %v, want %v", tt.bytes, err, tt.want)
			}
		})
	}
}

// FuzzDecodeHeader checks two things for all 12 bytes: decodeHeader does not
// panic, and a header that it accepts encodes to the same bytes again.
//
// go test runs it with the frames above. To try random bytes:
//
//	go test -fuzz FuzzDecodeHeader -fuzztime 10s .
func FuzzDecodeHeader(f *testing.F) {
	for _, fr := range frames {
		f.Add(fr.bytes[:])
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) < headerSize {
			return
		}
		in := [headerSize]byte(b)
		h, err := decodeHeader(in)
		if err != nil {
			return
		}
		if got := h.encode(); got != in {
			t.Errorf("decodeHeader(% x) = %+v, and that encodes to % x", in, h, got)
		}
	})
}

// FuzzReceive checks two things for all bytes that a peer can send: the
// session does not panic, and the peer cannot make its window larger or a
// stream hold more data than that window. The session has no goroutines here,
// so receive returns when it has read all the bytes.
func FuzzReceive(f *testing.F) {
	for _, fr := range frames {
		f.Add(fr.bytes[:])
	}
	// A stream from its SYN to its FIN.
	data := header{Type: typeData, StreamID: 1, Length: 5}
	f.Add(slices.Concat(encoded(syn(1)), encoded(data), []byte("hello"), encoded(fin(1))))

	f.Fuzz(func(t *testing.T, b []byte) {
		// The frames above use odd IDs, so the session is the server.
		s := newSession(fuzzConn{bytes.NewReader(b)}, true)
		if _, err := s.Open(); err != nil {
			t.Fatal(err)
		}
		// receive ends with Close, which would drop the streams to check.
		s.closeOnce.Do(func() {})
		s.receive()
		for id, st := range s.streams {
			// No Accept has taken the streams of the peer, so only the stream
			// from Open has the full window.
			limit := window
			if id == 2 {
				limit = fullWindow
			}
			if n := st.unread.Len(); int(st.fullWindow) != limit || n > limit {
				t.Errorf("stream %d holds %d bytes with a window of %d, want a window of %d and not more data", id, n, st.fullWindow, limit)
			}
		}
	})
}

// fuzzConn is a connection with a peer that sends fixed bytes and takes all
// that the session writes.
type fuzzConn struct{ *bytes.Reader }

func (fuzzConn) Write(p []byte) (int, error) { return len(p), nil }
func (fuzzConn) Close() error                { return nil }

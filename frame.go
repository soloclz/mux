package mux

import (
	"encoding/binary"
	"errors"
	"io"
)

// headerSize is the size of a frame header in bytes. Every frame starts with a
// header: version (1 byte), type (1), flags (2), stream ID (4), length (4).
// Fields of more than one byte are big endian.
const headerSize = 12

// Frame types. The type sets the meaning of the Length field of the header.
const (
	// typeData carries stream data. Length is the number of data bytes that
	// follow the header.
	typeData = iota // 0
	// typeWindowUpdate lets the peer send more data on a stream. Length is the
	// number of bytes to add to the window.
	typeWindowUpdate
	// typePing measures round-trip time or keeps the connection alive. Its
	// stream ID is 0. Length is a value that the reply sends back unchanged.
	typePing
	// typeGoAway tells the peer that the session accepts no new streams. Its
	// stream ID is 0. Length is the reason code.
	typeGoAway
)

// Frame flags. Each flag is one bit, so one header can carry more than one.
// The flags that open or end a stream can be on a typeData frame or on a
// typeWindowUpdate frame.
const (
	// flagSYN opens a stream. On a typePing frame it marks a request.
	flagSYN = 1 << iota
	// flagACK accepts a stream that the peer opened. On a typePing frame it
	// marks a reply.
	flagACK
	// flagFIN ends the sender's write side of a stream. The opposite direction
	// continues.
	flagFIN
	// flagRST ends a stream immediately in both directions.
	flagRST
)

// Errors from decodeHeader.
var (
	errInvalidVersion = errors.New("invalid version")
	errInvalidType    = errors.New("invalid type")
)

// header is a decoded frame header. It does not hold the version, which is
// always 0.
type header struct {
	Type     uint8  // one of the type constants
	Flags    uint16 // zero or more flag constants combined with |
	StreamID uint32 // 0 means the session, not a stream
	Length   uint32 // meaning depends on Type
}

// windowUpdate returns the header of a typeWindowUpdate frame. This end also
// uses such a frame to send SYN, ACK, FIN and RST.
func windowUpdate(id uint32, flags uint16, delta uint32) header {
	return header{Type: typeWindowUpdate, Flags: flags, StreamID: id, Length: delta}
}

// has returns true if h has at least one of flags.
func (h header) has(flags uint16) bool {
	return h.Flags&flags != 0
}

// encode returns the 12 bytes that represent h on the wire.
func (h header) encode() [headerSize]byte {
	var b [headerSize]byte
	b[1] = h.Type
	binary.BigEndian.PutUint16(b[2:4], h.Flags)
	binary.BigEndian.PutUint32(b[4:8], h.StreamID)
	binary.BigEndian.PutUint32(b[8:12], h.Length)

	return b
}

// decodeHeader parses a frame header that the peer sent. It returns
// errInvalidVersion if the version is not 0 and errInvalidType if the type is
// not one of the type constants. It does not check Flags, StreamID, or Length:
// the caller must not trust them.
func decodeHeader(b [headerSize]byte) (header, error) {
	var h header

	if b[0] != 0 {
		return h, errInvalidVersion
	}

	switch b[1] {
	case typeData, typeWindowUpdate, typePing, typeGoAway:
		h.Type = b[1]
	default:
		return h, errInvalidType
	}

	h.Flags = binary.BigEndian.Uint16(b[2:4])
	h.StreamID = binary.BigEndian.Uint32(b[4:8])
	h.Length = binary.BigEndian.Uint32(b[8:12])

	return h, nil
}

// readHeader reads the 12 bytes of one header from r into b and decodes them.
// The caller gives b and can use it again for the next header, so readHeader
// does not allocate. The error is that of the read or that of decodeHeader.
func readHeader(r io.Reader, b *[headerSize]byte) (header, error) {
	_, err := io.ReadFull(r, b[:])
	if err != nil {
		return header{}, err
	}
	return decodeHeader(*b)
}

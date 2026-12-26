// Package mux carries many streams over one connection. It implements the yamux
// protocol: https://github.com/hashicorp/yamux/blob/master/spec.md.
//
// The connection can be any [io.ReadWriteCloser], for example a TCP connection,
// a TLS connection or a WebSocket. One end makes a [Session] with [Client], and
// the other end with [Server]. After that the two ends are equal: each one
// starts streams with [Session.Open] and gets the streams of the other end from
// [Session.Accept].
//
// A [Stream] is also an io.ReadWriteCloser. [Stream.CloseWrite] ends one
// direction: a program can send a request, tell the peer that the request is
// complete, and read the reply until io.EOF. [Stream.Close] ends the two
// directions, and each stream must get a Close.
//
// # Terms
//
// The peer is the other end of the connection. FIN is the message of
// CloseWrite: no more data comes in this direction. RST is the message of
// Close: the stream has ended, and data can be missing if no FIN came before.
// The window of a stream is the number of bytes that one end can send before
// the other end reads.
//
// # Memory
//
// The peer can make a Session hold data that the program does not read: at
// most 1 MiB for a stream that the program never reads, and up to 4 MiB for a
// stream that the program has read before. A stream that waits for Accept
// holds at most 256 KiB. The number of streams that wait for Accept has a
// limit, but the number of streams that the program has accepted does not. A
// program that does not trust the peer must count its open streams, and stop
// its calls to Accept or close streams when there are too many.
//
// A Session also keeps at most about 4.1 MiB of buffers, for any number of
// streams.
package mux

import "errors"

// acceptBacklog is the number of streams that the peer can open before Accept
// takes them. The session refuses a stream above that number. Open uses the
// same number as the limit for the peer: see openSlots.
const acceptBacklog = 256

// sendBacklog is the number of frames that can wait in sendQueue. When
// the queue is full and one more frame must go out, the session ends: without
// a limit, a peer that sends frames and does not read the replies could use
// all the memory. A peer that reads can also fill the queue, if it sends pings
// or opens too many streams faster than the replies go out.
const sendBacklog = 64

// initialWindow is the window of a stream in each direction when the stream
// opens. The yamux specification gives this value, and the two ends use it
// until a window update changes it.
const initialWindow = 256 * 1024

// windowSize is the window that this end gives to the peer on a new stream. It
// can grow to maxWindowSize: see growAfterLapLocked.
const windowSize = 1024 * 1024

// maxWindowSize is the largest window that this end gives to the peer. It is
// also the largest payload that a data frame from the peer can have, because
// no frame can be larger than the window. A frame with a larger payload breaks
// the protocol.
//
// The peer can send at most one window on a stream for each round trip. With
// 4 MiB that is about 40 MB/s when a round trip takes 100 ms. A larger value
// uses more memory, and does not help a TCP connection that has the default
// buffers of Linux: their limit is about the same.
const maxWindowSize = 4 * 1024 * 1024

// minWindowUpdate is the smallest window update that Read sends. The peer
// cannot use the window that Read keeps back, so a large value makes a stream
// slow when a round trip is long: half of a window can cost half of the speed.
// A small value makes Read write more frames.
const minWindowUpdate = windowSize / 8

// maxSendPayload is the largest payload that Write puts in one data frame.
// While a frame goes out, no other stream can write to the connection, so a
// lower limit lets the other streams send sooner. It is the size of the
// buffer of io.Copy: one Write of a relay is one frame. The header is not part
// of it, and it is no limit for the frames of the peer.
const maxSendPayload = 32 * 1024

// maxSmallPayload is the largest payload of a small frame. A small frame does
// not wait for all the large ones: see largeFrameLock. With its header it fits
// in one TCP segment on most networks, so it takes almost no time from the
// other frames.
const maxSmallPayload = 1024

var (
	// ErrWriteClosed is the error of a Write on a stream after CloseWrite.
	ErrWriteClosed = errors.New("mux: write on closed stream")
	// ErrStreamClosed is the error of Read, Write and CloseWrite on a stream
	// that this end has ended with Close.
	ErrStreamClosed = errors.New("mux: read/write on closed stream")
	// ErrStreamReset is the error of Read, Write and CloseWrite on a stream
	// that the peer has ended with RST. The peer sends RST for a Close, and
	// to refuse a stream when too many streams wait for its Accept. If a
	// stream gets a Close and an RST, the one that comes first sets the
	// error. Read does not return it if the peer sent FIN before the RST.
	ErrStreamReset = errors.New("mux: read/write on reset stream")

	// ErrSessionClosed is the error of Open, Accept, Read, Write and
	// CloseWrite after the session has ended. A stream that ended with Close
	// or with an RST before that keeps its own error. Close of a stream
	// returns ErrSessionClosed too when it has an RST to send.
	ErrSessionClosed = errors.New("mux: session closed")
	// ErrStreamsExhausted is the error of Open when the session has used all
	// its stream IDs. The streams that are open continue. To open more
	// streams, the program makes a new Session.
	ErrStreamsExhausted = errors.New("mux: streams exhausted")
	// ErrGoAway is the error of Open after the peer has said that it accepts
	// no new streams. The streams that are open continue, and the peer can
	// still open streams. To open more streams, the program makes a new
	// Session.
	ErrGoAway = errors.New("mux: go away")

	// The errors below tell why the receive goroutine ends the session. The
	// program does not get them: after the end it gets ErrSessionClosed.

	// errProtocol means that the peer sent a frame that the protocol does not
	// permit.
	errProtocol = errors.New("mux: protocol error")
	// errSendQueueFull means that the peer asks for replies faster than it
	// reads them.
	errSendQueueFull = errors.New("mux: send queue full")
	// errPeerError means that the peer sent a GoAway with a code that is not 0.
	errPeerError = errors.New("mux: peer reported an error")
)

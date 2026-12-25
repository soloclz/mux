# mux

`mux` is a Go package that carries many streams over one connection. It
implements the [yamux protocol](https://github.com/hashicorp/yamux/blob/master/spec.md)
and uses only the standard library.

```
stream 1 ─┐                                              ┌─ stream 1
stream 3 ─┼─ Session ═════ one connection ═════ Session ─┼─ stream 3
stream 5 ─┘                                              └─ stream 5
```

Use it when a new connection is slow to open, or when only one connection can
pass. Each stream works like a connection of its own: a stream that waits does
not stop the others.

## Usage

Give each end of a connection to a `Session`. The connection can be any
`io.ReadWriteCloser`: a TCP connection, a TLS connection, a WebSocket. One end
uses `Client` and the other end uses `Server`. After that, each end can open
streams and accept streams.

This client sends a request, tells the server that the request is complete, and
reads the reply:

```go
import "github.com/soloclz/httptun/mux"

client := mux.Client(clientConn)
defer client.Close()

stream, err := client.Open()
if err != nil {
	log.Fatal(err)
}
defer stream.Close()

if _, err := stream.Write([]byte("hello")); err != nil {
	log.Fatal(err)
}
if err := stream.CloseWrite(); err != nil {
	log.Fatal(err)
}

reply, err := io.ReadAll(stream)
```

This server handles each stream in its own goroutine:

```go
func serve(session *mux.Session) {
	for {
		stream, err := session.Accept()
		if err != nil {
			return
		}
		go handle(stream)
	}
}

func handle(stream *mux.Stream) {
	defer stream.Close()

	request, err := io.ReadAll(stream)
	if err != nil {
		return
	}
	if _, err := stream.Write(bytes.ToUpper(request)); err != nil {
		return
	}
	stream.CloseWrite()
}
```

The full program is in [example_test.go](example_test.go).

## How a stream ends

| Call | On this end | On the peer |
|---|---|---|
| `Stream.CloseWrite` | `Write` returns `ErrWriteClosed`. `Read` continues. | `Read` returns the data that was sent, then `io.EOF`. `Write` continues. |
| `Stream.Close` | `Read` and `Write` return `ErrStreamClosed`. | `Read` and `Write` return `ErrStreamReset`. Data that the peer did not read is lost. |
| `Session.Close` | The methods return `ErrSessionClosed`, but `Read` first returns the data that arrived before. A stream that was complete still ends with `io.EOF`. | The same, when the peer sees that the connection closed. |

To end a stream without loss of data, call `CloseWrite`, read until `io.EOF`, and
then call `Close`. At that time `Close` sends nothing, and the peer can still
read all the data.

Call `Close` on each stream, also after `io.EOF`. A stream without a `Close`
stays in the memory of the session.

## Fixed values

These values have no setting:

| Value | Size |
|---|---|
| Window of a stream, in each direction | 256 KiB |
| Largest payload in one frame that `Write` sends | 32 KiB |
| Streams that wait for `Accept` | 256. The session refuses more. |
| Streams from `Open` that the peer has not answered | 256. Then `Open` waits. |
| Time between two keep-alive pings | 10 seconds |
| Time until a session ends when the peer does not answer | 20 to 30 seconds |

## Before you use it

- **Count your streams if you do not trust the peer.** The peer can make a session
  hold 256 KiB for each open stream, and the number of streams that you have
  accepted has no limit.
- **The package does not encrypt or authenticate.** Do that in the connection,
  for example with TLS.
- **A `Stream` has no deadlines, and `Open` and `Accept` take no context.** To
  stop a `Read` that waits, or a `Write` that waits until the peer reads, call
  `Close` on the stream. If the connection itself takes no more data, or to stop
  an `Open` or an `Accept` that waits, call `Close` on the session.

## Use with hashicorp/yamux

`mux` works with [hashicorp/yamux](https://github.com/hashicorp/yamux) on the
other end, as the client and as the server. The tests for this used v0.1.2. They
are not in this repository, so that the module does not depend on it.

If a program closes a stream from `Open` before hashicorp/yamux has accepted it,
hashicorp/yamux does not answer that stream. After 256 such streams `Open` waits
until the session ends. Two ends that use `mux` do not have this problem.

## Development

```sh
go test ./...
go test -race ./...
go vet ./...
gofmt -l .
```

# mux

`mux` is a Go package that carries many streams over one connection. It
implements the [yamux protocol](https://github.com/hashicorp/yamux/blob/master/spec.md)
and uses only the standard library.

```
stream 1 ─┐                                              ┌─ stream 1
stream 3 ─┼─ Session ═════ one connection ═════ Session ─┼─ stream 3
stream 5 ─┘                                              └─ stream 5
```

## Install

```sh
go get github.com/soloclz/mux
```

The API can change until version 1.

## Usage

The connection can be any `io.ReadWriteCloser`. One end uses `Client` and the
other end uses `Server`. After that, each end can open and accept streams.

```go
// On one end:
session := mux.Client(conn)
stream, err := session.Open()

// On the other end:
session := mux.Server(conn)
stream, err := session.Accept()
```

A stream is also an `io.ReadWriteCloser`. `CloseWrite` ends one direction: the
peer reads `io.EOF` and can still reply. `Close` ends the two directions. Call
`Close` on each stream when you do not use it any more.

When the peer must get all the data, call `CloseWrite` before `Close`. `Close`
alone can drop data that the peer has not read. If the peer uses an older
version or a different yamux package, also read until `io.EOF` before `Close`.

[example_test.go](example_test.go) has a full client and server. The
[package documentation](https://pkg.go.dev/github.com/soloclz/mux) has the details.

## Limits

- The package does not encrypt or authenticate. Do that in the connection, for
  example with TLS.
- Each stream can hold 1 MiB of data from the peer, or up to 4 MiB after you
  have read from it. The number of streams that you accept has no limit. Count
  them if you do not trust the peer.
- Each session also keeps at most about 4.1 MiB of buffers.
- A stream moves at most 4 MiB for each round trip of the network, or less if
  the peer gives a smaller window.

## License

[MIT](LICENSE)

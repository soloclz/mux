package mux_test

import (
	"bytes"
	"fmt"
	"io"
	"log"
	"net"

	"github.com/soloclz/httptun/mux"
)

// The client sends a request on a stream and reads the reply. CloseWrite tells
// the server that the request is complete, and the client can still read.
func Example() {
	// A program uses a real connection, for example from net.Dial and from
	// Accept of a net.Listener. Here the two ends are in one process.
	clientConn, serverConn := net.Pipe()

	server := mux.Server(serverConn)
	defer server.Close()
	go serve(server)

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
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s\n", reply)
	// Output: HELLO
}

// serve handles each stream of the session in its own goroutine, until the
// session ends.
func serve(session *mux.Session) {
	for {
		stream, err := session.Accept()
		if err != nil {
			return
		}
		go handle(stream)
	}
}

// handle reads a request until its end and sends it back in upper case.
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

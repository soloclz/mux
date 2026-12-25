package mux_test

import (
	"fmt"
	"io"
	"log"
	"net"
	"sync"

	"github.com/soloclz/httptun/mux"
)

// Three streams use one connection at the same time. A stream that waits does
// not stop the other streams.
func ExampleSession_Open() {
	a, b := net.Pipe()
	client, server := mux.Client(a), mux.Server(b)
	defer client.Close()
	defer server.Close()

	// The server sends back what it reads.
	go func() {
		for {
			stream, err := server.Accept()
			if err != nil {
				return
			}
			go func() {
				defer stream.Close()
				io.Copy(stream, stream)
				stream.CloseWrite()
			}()
		}
	}()

	replies := make([]string, 3)
	var wg sync.WaitGroup
	for i := range replies {
		wg.Go(func() {
			stream, err := client.Open()
			if err != nil {
				log.Print(err)
				return
			}
			defer stream.Close()

			fmt.Fprintf(stream, "message %d", i)
			stream.CloseWrite()
			reply, err := io.ReadAll(stream)
			if err != nil {
				log.Print(err)
				return
			}
			replies[i] = string(reply)
		})
	}
	wg.Wait()

	for _, reply := range replies {
		fmt.Println(reply)
	}
	// Output:
	// message 0
	// message 1
	// message 2
}

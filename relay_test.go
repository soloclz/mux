package mux

import (
	"io"
)

// halfCloser is a stream that can end its write side alone: a Stream or a TCP
// connection.
type halfCloser interface {
	io.ReadWriteCloser
	CloseWrite() error
}

// relay copies data between x and y in the two directions, as a tunnel does.
// When one of them reaches io.EOF, relay calls CloseWrite on the other one.
// When a copy fails, relay closes the two, so that the other copy ends. It
// always closes the two before it returns, and returns the first error.
func relay(x, y io.ReadWriteCloser) error {
	defer x.Close()
	defer y.Close()

	done := make(chan error, 2)
	run := func(dst, src io.ReadWriteCloser) {
		_, err := io.Copy(dst, src)
		if err == nil {
			err = dst.(halfCloser).CloseWrite()
		}
		done <- err
	}
	go run(y, x)
	go run(x, y)

	err := <-done
	if err != nil {
		x.Close()
		y.Close()
	}
	if second := <-done; err == nil {
		err = second
	}
	return err
}

package mux

import (
	"bytes"
	"io"
	"maps"
	"slices"
	"sync/atomic"
	"time"
)

// keepAliveInterval is the time between two pings of a session. Two pings
// without an answer end the session, after 20 to 30 seconds. The pings also
// keep the connection open: an HTTP proxy can close a connection that carries
// nothing for one minute.
const keepAliveInterval = 10 * time.Second

// activityReader reads from r and sets unansweredPings to 0 each time data
// arrives. It sees each part of a frame, because on a slow connection a
// payload can take longer than keepAliveInterval.
type activityReader struct {
	r               io.Reader
	unansweredPings *atomic.Int32
}

// Read implements io.Reader.
func (ar *activityReader) Read(p []byte) (int, error) {
	n, err := ar.r.Read(p)
	if n > 0 {
		ar.unansweredPings.Store(0)
	}
	return n, err
}

// keepAlive sends a ping at each keepAliveInterval, and ends the session when
// nothing has arrived since the last two. All data from the peer counts as an
// answer, because the reply to a ping can wait behind a lot of data. It also
// calls releaseBuffers each time.
//
// It never writes to conn: when the network stops, a write can wait without a
// limit, and then no goroutine would look at the time.
func (s *Session) keepAlive() {
	t := time.NewTicker(keepAliveInterval)
	defer t.Stop()

	for {
		select {
		case <-s.closedEvent:
			return
		case <-t.C:
			if s.unansweredPings.Load() > 1 {
				s.Close()
				return
			}
			// Count the ping before it goes out, because the answer can
			// arrive immediately.
			s.unansweredPings.Add(1)

			h := header{Type: typePing, Flags: flagSYN, StreamID: 0, Length: 0}
			if !s.enqueue(h) {
				s.Close()
				return
			}
			s.releaseBuffers()
		}
	}
}

// releaseBuffers frees the memory of each stream that has no unread data. If
// not, a stream would keep the memory of its largest burst until Close.
func (s *Session) releaseBuffers() {
	s.streamsLock.Lock()
	streams := slices.Collect(maps.Values(s.streams))
	s.streamsLock.Unlock()

	for _, stream := range streams {
		stream.stateLock.Lock()
		if stream.unread.Len() == 0 {
			stream.unread = bytes.Buffer{}
		}
		stream.stateLock.Unlock()
	}
}

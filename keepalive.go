package mux

import (
	"io"
	"sync/atomic"
	"time"
)

// keepAliveInterval is the time between two pings of a session. The session
// ends when two pings, one after the other, get no answer: see keepAlive. Thus
// it finds a peer that does not answer any more after 20 to 30 seconds, and a
// short interruption of the network does not end it. The pings also keep a
// connection open that no stream uses: an HTTP proxy can close a connection
// that carries nothing, and one minute is a usual limit.
const keepAliveInterval = 10 * time.Second

// activityReader reads from r and records that the peer is there: each Read
// that gets data sets unansweredPings to 0. The receive goroutine reads the
// headers and the payloads through it. It records each part of a frame and not
// only a full frame, because on a slow connection a payload can take longer
// than keepAliveInterval.
type activityReader struct {
	r               io.Reader
	unansweredPings *atomic.Int32
}

// Read implements io.Reader. The result is that of r.
func (ar *activityReader) Read(p []byte) (int, error) {
	n, err := ar.r.Read(p)
	if n > 0 {
		ar.unansweredPings.Store(0)
	}
	return n, err
}

// keepAlive sends a ping at each keepAliveInterval, until the session ends. It
// ends the session when nothing has arrived since the last two pings. It is a
// goroutine of its own, and it never writes to conn: when the network stops, a
// write can wait without a limit, and then no goroutine would look at the time.
// The ping goes to sendQueue, and writeQueued writes it.
//
// All data from the peer counts as an answer, not only the reply to a ping: on
// a slow connection the reply can wait behind a lot of data. In the worst case
// only the pings of the peer arrive in time. The peer sends one in each
// interval, but its clock is not the same, so one interval can be without a
// ping. That is why one interval without data does not end the session.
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
			// Count the ping before it goes out. After it, the answer could
			// arrive first, and then the ping would count as not answered.
			s.unansweredPings.Add(1)

			h := header{Type: typePing, Flags: flagSYN, StreamID: 0, Length: 0}
			if !s.enqueue(h) {
				s.Close()
				return
			}
		}
	}
}

package socketio

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// group is one encoded message: the envelope and its attachments, written together.
type group struct {
	text        []byte
	attachments [][]byte
	size        int
}

// encodeGroup encodes p. The result shares no memory with p.
func encodeGroup(p parser.Packet, limits parser.Limits) (group, error) {
	text, attachments, err := parser.Encode(p, limits)
	if err != nil {
		return group{}, limitError(err)
	}
	g := group{text: text, attachments: attachments, size: len(text)}
	for _, b := range attachments {
		g.size += len(b)
	}
	return g, nil
}

// limitError adds the root sentinel to a limit error of the parser.
func limitError(err error) error {
	switch {
	case errors.Is(err, parser.ErrTooLarge):
		return fmt.Errorf("%w: %w", ErrMessageTooLarge, err)
	case errors.Is(err, parser.ErrTooManyAttachments):
		return fmt.Errorf("%w: %w", ErrTooManyAttachments, err)
	}
	return err
}

// outbound is the bounded queue of message groups of one session. The group being
// written counts towards the budgets until it is done.
type outbound struct {
	maxGroups, maxBytes int

	mu     sync.Mutex
	wake   chan struct{} // holds a token when groups or closed changed
	idle   chan struct{} // closed while nothing is queued or being written
	groups []group
	count  int
	bytes  int
	closed bool
}

func newOutbound(maxGroups, maxBytes int) *outbound {
	q := &outbound{maxGroups: maxGroups, maxBytes: maxBytes, wake: make(chan struct{}, 1), idle: make(chan struct{})}
	close(q.idle)
	return q
}

func (q *outbound) signal() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

func (q *outbound) push(g group) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return ErrSocketClosed
	}
	if q.count >= q.maxGroups || g.size > q.maxBytes-q.bytes {
		return ErrWriteBufferFull
	}
	if q.count == 0 {
		q.idle = make(chan struct{})
	}
	q.count++
	q.bytes += g.size
	q.groups = append(q.groups, g)
	q.signal()
	return nil
}

// next waits for a group; false once the queue is closed.
func (q *outbound) next() (group, bool) {
	for {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return group{}, false
		}
		if len(q.groups) > 0 {
			g := q.groups[0]
			q.groups[0] = group{}
			q.groups = q.groups[1:]
			q.mu.Unlock()
			return g, true
		}
		q.mu.Unlock()
		<-q.wake
	}
}

// done returns the budget of a written group.
func (q *outbound) done(g group) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	q.count--
	q.bytes -= g.size
	if q.count == 0 {
		close(q.idle)
	}
}

// close discards what is queued. Later pushes return ErrSocketClosed.
func (q *outbound) close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	q.closed = true
	q.groups = nil
	if q.count > 0 {
		close(q.idle)
	}
	q.signal()
}

// drained waits until every queued group was written or the queue was closed.
func (q *outbound) drained(ctx context.Context) error {
	q.mu.Lock()
	idle := q.idle
	q.mu.Unlock()
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

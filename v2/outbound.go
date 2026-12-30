package socketio

import (
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

const (
	// pollingBody bounds the messages of one polling response: what a Go polling client
	// reads by default, less 1 KiB for the control packets that can share the response.
	pollingBody = payload.DefaultMaxPayload - 1<<10

	// controlBytes bounds a packet that the server sends on its own, without the name of
	// its namespace.
	controlBytes = 8 << 10
)

// group is one encoded message: the envelope and its attachments, written together.
type group struct {
	text        []byte
	attachments [][]byte
	size        int // bytes that count towards Options.OutboundQueueBytes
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

// encodeControl encodes a packet that the server sends on its own. Options.MaxEventBytes
// limits events and does not apply to it.
func encodeControl(t parser.Type, nsp string, data []byte) (group, error) {
	return encodeGroup(parser.Packet{Type: t, Namespace: nsp, Data: data},
		parser.Limits{MaxEventBytes: controlBytes + len(nsp)})
}

// fits returns ErrMessageTooLarge when a message of g is larger than limit, which a
// websocket transport refuses to write. The type byte of the envelope counts; an attachment
// has none.
func (g *group) fits(limit int) error {
	if len(g.text) >= limit {
		return fmt.Errorf("%w: an envelope of %d bytes and its type byte pass the %d bytes of Engine.MaxPayload",
			ErrMessageTooLarge, len(g.text), limit)
	}
	for _, b := range g.attachments {
		if len(b) > limit {
			return fmt.Errorf("%w: an attachment of %d bytes passes the %d bytes of Engine.MaxPayload",
				ErrMessageTooLarge, len(b), limit)
		}
	}
	return nil
}

// limitError adds the sentinel of this package to a limit error of the parser.
func limitError(err error) error {
	switch {
	case errors.Is(err, parser.ErrTooLarge):
		return fmt.Errorf("%w: %w", ErrMessageTooLarge, err)
	case errors.Is(err, parser.ErrTooManyAttachments):
		return fmt.Errorf("%w: %w", ErrTooManyAttachments, err)
	}
	return err
}

// polled returns the bytes of g in a polling response: a type byte for each message,
// base64 for the attachments and a separator before each of them.
func (g *group) polled() int {
	n := 1 + len(g.text)
	for _, b := range g.attachments {
		n += 2 + base64.StdEncoding.EncodedLen(len(b))
	}
	return n
}

// messages returns the messages of groups: each envelope is followed by its attachments.
func messages(groups []group) []payload.Packet {
	n := len(groups)
	for i := range groups {
		n += len(groups[i].attachments)
	}
	ps := make([]payload.Packet, 0, n)
	for _, g := range groups {
		ps = append(ps, payload.Packet{Frame: frame.String, Type: packet.MESSAGE, Data: g.text})
		for _, b := range g.attachments {
			ps = append(ps, payload.Packet{Frame: frame.Binary, Type: packet.MESSAGE, Data: b})
		}
	}
	return ps
}

// outbound is the bounded queue of the message groups of one session. A group counts
// towards both budgets from its push until it is written.
//
// The queue is open, then sealed or closed, and a sealed one closes in the end. Sealed, it
// takes no group and the queued ones are still written; closed, it has discarded them. A
// push that exceeds a budget closes the queue itself, so one sender alone sees
// ErrWriteBufferFull, however many meet the full queue.
//
// The senders push. One goroutine, the writer of the session, calls wait, take and done.
// mu is the innermost lock (session).
type outbound struct {
	maxGroups, maxBytes int
	wake                chan struct{} // holds a token when the writer has to look again

	mu     sync.Mutex
	groups []group // queued and not taken
	count  int     // groups queued or being written
	bytes  int     // of these groups
	sealed bool
	closed bool
}

func newOutbound(maxGroups, maxBytes int) *outbound {
	return &outbound{maxGroups: maxGroups, maxBytes: maxBytes, wake: make(chan struct{}, 1)}
}

func (q *outbound) signal() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// push queues g. It returns ErrSocketClosed when the queue is sealed or closed, and
// ErrWriteBufferFull when g exceeds a budget, which closes the queue: the caller then ends
// the session, after it has released the lock of its socket.
func (q *outbound) push(g group) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.sealed || q.closed {
		return ErrSocketClosed
	}
	if q.count >= q.maxGroups || g.size > q.maxBytes-q.bytes {
		q.discard()
		return ErrWriteBufferFull
	}
	q.add(g)
	return nil
}

// pushFarewell queues the DISCONNECT g behind everything accepted before it, past a full
// queue: it is small, and there is at most one for each CONNECT ack. A sealed or closed
// queue drops it.
func (q *outbound) pushFarewell(g group) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.sealed && !q.closed {
		q.add(g)
	}
}

// add queues g; mu is held.
func (q *outbound) add(g group) {
	q.count++
	q.bytes += g.size
	q.groups = append(q.groups, g)
	q.signal()
}

// wait waits until a group is queued. It returns false once the queue is closed, or sealed
// with every group written.
func (q *outbound) wait() bool {
	for {
		q.mu.Lock()
		queued, ended := len(q.groups) > 0, q.sealed || q.closed
		q.mu.Unlock()
		if queued || ended {
			return queued
		}
		<-q.wake
	}
}

// take returns the first queued group and with it the groups after it while the polling
// body of all stays within limit; none when the queue was closed since wait. The result is a
// copy: a writer that is held in a write would otherwise keep, with an array of the queue,
// messages that the queue has discarded.
func (q *outbound) take(limit int) []group {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.groups) == 0 {
		return nil
	}
	n, body := 1, q.groups[0].polled()
	for ; n < len(q.groups); n++ {
		if body += 1 + q.groups[n].polled(); body > limit {
			break
		}
	}
	groups := slices.Clone(q.groups[:n])
	clear(q.groups[:n]) // the array stays with the queue
	q.groups = q.groups[n:]
	return groups
}

// done returns the budget of groups, which take returned.
func (q *outbound) done(groups []group) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for i := range groups {
		q.count--
		q.bytes -= groups[i].size
	}
}

// seal stops the queue for new groups and reports whether nothing is queued or being
// written.
func (q *outbound) seal() (drained bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.sealed = true
	q.signal()
	return q.count == 0
}

// unsent reports whether a queue that nobody has closed holds a group or has one being
// written.
func (q *outbound) unsent() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return !q.closed && q.count > 0
}

// close discards what is queued.
func (q *outbound) close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.discard()
}

// discard closes the queue; mu is held. The groups being written keep their budget until
// done.
func (q *outbound) discard() {
	for i := range q.groups {
		q.count--
		q.bytes -= q.groups[i].size
	}
	q.groups = nil
	q.closed = true
	q.signal()
}

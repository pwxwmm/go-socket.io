package socketio

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"sync"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// Room names a set of sockets of one namespace.
type Room string

// SocketID identifies a socket. It aliases Room because every socket is
// automatically in the room named by its ID, so the ID can select that room, as in
// nsp.To("room").Except(s.ID()). The alias is part of the contract: SocketID and Room
// are the same type and cannot be separated later without a breaking change.
type SocketID = Room

// Socket is one client's connection to one namespace. It implements Endpoint. Its methods
// are safe for concurrent use. A nil or zero Socket behaves as one that has ended.
//
// A Socket is connected from its CONNECT ack until its one end, and does not connect again:
// the next CONNECT of the client creates another Socket.
type Socket struct {
	id      SocketID
	nsp     *Namespace // nil only in the zero Socket, as ses, ctx and cancel
	ses     *session
	created time.Time
	ctx     context.Context
	cancel  context.CancelFunc

	// mu orders the CONNECT ack, the packets sent and the DISCONNECT in the queue of the
	// session, and every change of the membership in the adapter with the end of the socket.
	// It is the outermost lock (session).
	mu     sync.Mutex
	ended  bool
	reason string // of the end
}

var _ Endpoint = (*Socket)(nil)

func newSocket(n *Namespace, ses *session) *Socket {
	s := &Socket{id: newSocketID(), nsp: n, ses: ses, created: time.Now()}
	s.ctx, s.cancel = context.WithCancel(ses.ctx)
	return s
}

// newSocketID returns 20 random characters of 6 bits, as Node.
func newSocketID() SocketID {
	var b [15]byte
	_, _ = rand.Read(b[:]) // never fails
	return SocketID(base64.RawURLEncoding.EncodeToString(b[:]))
}

// ID returns the socket ID, or "" for a nil Socket.
func (s *Socket) ID() SocketID {
	if s == nil {
		return ""
	}
	return s.id
}

// Context returns the lifecycle context of the socket. It has the values of the context of
// the HTTP request that opened the session, not its deadline or cancellation, and is
// cancelled once, when the socket ends. The context of a nil or zero Socket is cancelled.
func (s *Socket) Context() context.Context {
	if s == nil || s.ctx == nil {
		return endedContext
	}
	return s.ctx
}

// endedContext is the context of a nil or zero Socket.
var endedContext = func() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}()

// Connected reports whether the socket has not ended: s.Context().Err() == nil.
func (s *Socket) Connected() bool { return s.Context().Err() == nil }

// open makes the socket the one of its namespace, puts it in the room of its ID and queues
// its CONNECT ack. The error is errConnected when the namespace has a socket,
// ErrWriteBufferFull when the ack does not fit, whereupon the caller ends the session, and
// ErrSocketClosed when the session has ended or drains. A socket that is registered but not
// answered is ended with its session.
func (s *Socket) open() error {
	ack, err := encodeControl(parser.Connect, s.nsp.name, []byte(`{"sid":"`+string(s.id)+`"}`))
	if err != nil {
		s.cancel()
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ses.register(s); err != nil {
		s.ended = true
		s.cancel()
		return err
	}
	s.nsp.adapter.AddAll(s.id, []Room{s.id})
	return s.ses.out.push(ack)
}

// end ends the socket once, for reason. It is the only function that ends a socket: it
// removes the socket from the adapter, cancels its context, frees its namespace on the
// session and, with farewell, queues a DISCONNECT behind the packets the socket has sent.
// When end returns, all that has happened, also when another goroutine did it. It reports
// whether this call ended the socket. The caller holds no lock.
func (s *Socket) end(reason string, farewell bool) bool {
	var disconnect *group
	if farewell {
		if g, err := encodeControl(parser.Disconnect, s.nsp.name, nil); err == nil { // the ack had the same name
			disconnect = &g
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return false
	}
	s.ended, s.reason = true, reason
	s.nsp.adapter.DelAll(s.id)
	s.cancel()
	s.ses.release(s, disconnect) // last: session.endSockets takes its absence for the end
	return true
}

// receive takes an EVENT or ACK for the connected socket. It runs on the reader.
func (s *Socket) receive(p parser.Packet) { s.ses.dropped(p) }

// Disconnect ends the socket: it queues a DISCONNECT behind the packets already sent and
// leaves the Engine.IO session and its other sockets open. The client does not reconnect to
// the namespace by itself. Before Disconnect returns, the context of the socket is cancelled
// and the socket has left its rooms. A full outbound queue does not hinder it. It is
// idempotent and returns nil, also for a socket that has ended.
func (s *Socket) Disconnect() error {
	if s != nil && s.ses != nil {
		s.end(reasonServerDisconnect, true)
	}
	return nil
}

// SendPacket implements Endpoint. It accepts an EVENT without an acknowledgement ID and
// sends it to the namespace of the socket, whatever p.Namespace is; any other packet is
// parser.ErrInvalid. A nil error means that the packet is queued, not that the client has
// received it.
//
// The error matches ErrSocketClosed once the socket has ended, the error of ctx when ctx has
// ended, ErrMessageTooLarge or ErrTooManyAttachments past the limits of Options, which leaves
// the session open, and ErrWriteBufferFull when the packet does not fit in the outbound queue of the session. The
// last closes the session with all its sockets and discards the queue; of the calls that
// meet the full queue one gets that error and the others ErrSocketClosed.
func (s *Socket) SendPacket(ctx context.Context, p parser.Packet) error {
	if !s.Connected() {
		return ErrSocketClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.Type != parser.Event || p.ID != nil {
		return parser.ErrInvalid
	}
	p.Namespace = s.nsp.name
	g, err := s.nsp.srv.encode(p)
	if err != nil {
		return err
	}
	return s.send(g)
}

// send queues g. An overflow of the queue ends the session.
func (s *Socket) send(g group) error {
	s.mu.Lock()
	err := ErrSocketClosed
	if !s.ended {
		err = s.ses.out.push(g)
	}
	s.mu.Unlock()
	if errors.Is(err, ErrWriteBufferFull) {
		s.ses.fail(reasonWriteBufferFull, s.nsp.name, err)
	}
	return err
}

// RequestAck implements Endpoint. The skeleton always returns ErrNotImplemented.
func (*Socket) RequestAck(context.Context, parser.Packet) (parser.Arguments, error) {
	return parser.Arguments{}, ErrNotImplemented
}

// Join adds the socket to rooms. The skeleton always returns ErrNotImplemented.
func (*Socket) Join(...Room) error { return ErrNotImplemented }

// Leave removes the socket from rooms. The skeleton always returns ErrNotImplemented.
func (*Socket) Leave(...Room) error { return ErrNotImplemented }

package socketio

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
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

type socketState int

const (
	stateAuth       socketState = iota // the middleware runs; the socket is in no room
	stateConnecting                    // in its rooms; the CONNECT packet is not queued yet
	stateOpen
	stateClosed
)

// Socket is one client's connection to one namespace. It implements Endpoint. Its
// methods are safe for concurrent use.
type Socket struct {
	id     SocketID
	nsp    *Namespace
	ses    *session
	ctx    context.Context
	cancel context.CancelFunc
	jobs   chan job
	done   chan struct{} // closed once the socket has ended

	mu        sync.Mutex
	state     socketState
	reason    string    // of the end
	opened    time.Time // when CONNECT was queued
	early     []Room    // joined while the middleware runs
	held      []group   // sent before the CONNECT packet
	heldBytes int
	jobBytes  int
	acks      map[uint64]chan parser.Arguments
}

var _ Endpoint = (*Socket)(nil)

func newSocket(n *Namespace, ses *session) *Socket {
	s := &Socket{
		id: newSocketID(), nsp: n, ses: ses,
		jobs: make(chan job, n.srv.opts.HandlerQueueEvents),
		done: make(chan struct{}),
		acks: make(map[uint64]chan parser.Arguments),
	}
	s.ctx, s.cancel = context.WithCancel(ses.ctx)
	return s
}

func newSocketID() SocketID {
	var b [15]byte
	_, _ = rand.Read(b[:]) // never fails since Go 1.24
	return SocketID(base64.RawURLEncoding.EncodeToString(b[:]))
}

// ID returns the socket ID, or "" for a nil Socket.
func (s *Socket) ID() SocketID {
	if s == nil {
		return ""
	}
	return s.id
}

// Context returns the lifecycle context of the socket. It carries the values of the
// handshake request and of the Engine.IO SessionOpen hook, and is cancelled once when the
// socket ends. It is the background context for a Socket the server did not create.
func (s *Socket) Context() context.Context {
	if s == nil || s.ctx == nil {
		return context.Background()
	}
	return s.ctx
}

func (s *Socket) info() SocketInfo {
	return SocketInfo{SID: s.ses.conn.ID(), SocketID: string(s.id), Namespace: s.nsp.name}
}

func (s *Socket) parserLimits() parser.Limits {
	if s == nil || s.nsp == nil {
		return parser.Limits{}
	}
	return s.nsp.srv.limits
}

// SendPacket implements Endpoint. It accepts an EVENT without an acknowledgement ID and
// sends it to the namespace of the socket, whatever p.Namespace is. A nil error means
// the packet was queued. It returns an error matching ErrSocketClosed once the socket has
// ended, and one matching ErrWriteBufferFull when the outbound queue of the session is
// full, which also closes the session.
func (s *Socket) SendPacket(ctx context.Context, p parser.Packet) error {
	if s == nil || s.ses == nil {
		return ErrSocketClosed
	}
	if p.Type != parser.Event || p.ID != nil {
		return parser.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.sendPacket(p)
}

func (s *Socket) sendPacket(p parser.Packet) error {
	p.Namespace = s.nsp.name
	g, err := encodeGroup(p, s.nsp.srv.limits)
	if err != nil {
		return err
	}
	s.mu.Lock()
	switch s.state {
	case stateClosed:
		err = ErrSocketClosed
	case stateOpen:
		err = s.ses.out.push(g)
	default: // waits behind the CONNECT packet
		o := &s.nsp.srv.opts
		if len(s.held) >= o.OutboundQueueGroups || g.size > o.OutboundQueueBytes-s.heldBytes {
			err = ErrWriteBufferFull
			break
		}
		s.held = append(s.held, g)
		s.heldBytes += g.size
	}
	s.mu.Unlock()
	return s.ses.checkOverflow(err, s.info())
}

// RequestAck implements Endpoint. It sends the EVENT p with a new acknowledgement ID and
// waits for the answer. The wait ends with an error matching ErrAckTimeout after
// Options.AckTimeout, with the error of ctx, or with ErrSocketClosed when the socket
// ends. It returns ErrTooManyPendingAcks past Options.MaxPendingAcks and the errors of
// SendPacket.
func (s *Socket) RequestAck(ctx context.Context, p parser.Packet) (parser.Arguments, error) {
	if s == nil || s.ses == nil {
		return parser.Arguments{}, ErrSocketClosed
	}
	name, _, err := parser.EventArguments(p)
	if err != nil {
		return parser.Arguments{}, err
	}
	hooks := s.nsp.srv.hooks
	info := EmitInfo{Socket: s.info(), Event: name}
	id, idErr := s.ses.nextAck()
	info.AckID = id
	ctx = hooks.EmitStart(ctx, info)
	start := time.Now()
	args, err := parser.Arguments{}, idErr
	if err == nil {
		args, err = s.requestAck(ctx, p, id)
	}
	hooks.EmitEnd(ctx, info, err, time.Since(start))
	return args, err
}

func (s *Socket) requestAck(ctx context.Context, p parser.Packet, id uint64) (parser.Arguments, error) {
	if err := ctx.Err(); err != nil {
		return parser.Arguments{}, err
	}
	reply := make(chan parser.Arguments, 1)
	s.mu.Lock()
	switch {
	case s.state == stateClosed:
		s.mu.Unlock()
		return parser.Arguments{}, ErrSocketClosed
	case len(s.acks) >= s.nsp.srv.opts.MaxPendingAcks:
		s.mu.Unlock()
		return parser.Arguments{}, ErrTooManyPendingAcks
	}
	s.acks[id] = reply
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.acks, id)
		s.mu.Unlock()
	}()

	p.ID = &id
	if err := s.sendPacket(p); err != nil {
		return parser.Arguments{}, err
	}
	timeout := time.NewTimer(s.nsp.srv.opts.AckTimeout)
	defer timeout.Stop()
	select {
	case args := <-reply:
		return args, nil
	case <-ctx.Done():
		// The context of a handler ends with the socket; report that, not a cancellation.
		if s.ctx.Err() != nil {
			return parser.Arguments{}, errors.Join(ErrSocketClosed, ctx.Err())
		}
		return parser.Arguments{}, ctx.Err()
	case <-s.done:
		return parser.Arguments{}, ErrSocketClosed
	case <-timeout.C:
		return parser.Arguments{}, ErrAckTimeout
	}
}

// resolve hands an ACK to its request. A late, duplicate or unknown ID is ignored.
func (s *Socket) resolve(id uint64, args parser.Arguments) {
	s.mu.Lock()
	reply := s.acks[id]
	delete(s.acks, id)
	s.mu.Unlock()
	if reply != nil {
		reply <- args
	}
}

// Join adds the socket to rooms. Rooms joined in a middleware take effect once every
// middleware has accepted the socket. It returns ErrSocketClosed once the socket has
// ended.
func (s *Socket) Join(rooms ...Room) error {
	if s == nil || s.nsp == nil {
		return ErrSocketClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch s.state {
	case stateClosed:
		return ErrSocketClosed
	case stateAuth:
		s.early = append(s.early, rooms...)
	default:
		s.nsp.adapter.AddAll(s.id, rooms)
	}
	return nil
}

// Leave removes the socket from rooms. A socket that has ended is in no room, and Leave
// returns nil.
func (s *Socket) Leave(rooms ...Room) error {
	if s == nil || s.nsp == nil {
		return ErrSocketClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch s.state {
	case stateClosed:
	case stateAuth:
		s.early = slices.DeleteFunc(s.early, func(r Room) bool { return slices.Contains(rooms, r) })
	default:
		for _, r := range rooms {
			s.nsp.adapter.Del(s.id, r)
		}
	}
	return nil
}

// Disconnect ends the socket with a DISCONNECT packet, behind the messages already
// queued, and leaves the Engine.IO session open. Before it returns, the context is
// cancelled and the socket has left its rooms. It does not wait for OnDisconnect, so a
// handler may call it. It is idempotent.
func (s *Socket) Disconnect() error {
	if s == nil || s.ses == nil {
		return nil
	}
	g, err := encodeGroup(parser.Packet{Type: parser.Disconnect, Namespace: s.nsp.name}, s.nsp.srv.limits)
	if err != nil {
		return err
	}
	s.finish(reasonServerDisconnect, &g)
	return nil
}

func (s *Socket) end(reason string) { s.finish(reason, nil) }

// finish ends the socket once: it queues farewell when the client knows the socket,
// removes the socket everywhere and lets the worker report the end.
func (s *Socket) finish(reason string, farewell *group) {
	s.mu.Lock()
	if s.state == stateClosed {
		s.mu.Unlock()
		return
	}
	var err error
	if s.state == stateOpen && farewell != nil {
		err = s.ses.out.push(*farewell)
	}
	s.state = stateClosed
	s.reason = reason
	s.held = nil
	s.mu.Unlock()

	s.ses.remove(s)
	s.nsp.remove(s)
	s.nsp.adapter.DelAll(s.id)
	s.cancel()
	close(s.done)
	_ = s.ses.checkOverflow(err, s.info())
}

// connect is the CONNECT task: the middleware, OnConnect and the answer. The answer is
// sent at the deadline at the latest; the CONNECT slot is held until the callbacks
// returned.
func (s *Socket) connect(auth json.RawMessage) {
	hooks, info, start := s.nsp.srv.hooks, s.info(), time.Now()
	hctx := hooks.ConnectStart(s.ctx, info)
	ctx, cancel := context.WithTimeout(handlerContext{s.ctx, hctx}, s.nsp.srv.opts.ConnectTimeout)
	defer cancel()

	var once sync.Once
	settle := func(err error) {
		once.Do(func() {
			if err == nil {
				err = s.open()
			}
			if err != nil {
				s.end(reasonServerDisconnect)
				s.ses.connectError(s.nsp.name, err)
			}
			hooks.ConnectEnd(hctx, info, err, time.Since(start))
		})
	}
	stop := context.AfterFunc(ctx, func() { settle(ctx.Err()) })
	defer stop()

	if err := s.nsp.admit(ctx, s, auth); err != nil {
		s.ses.release(s.nsp.name) // first, so that the client may retry at once
		settle(err)
		return
	}
	settle(nil)
	s.ses.release(s.nsp.name)
}

// enter puts a socket the middleware accepted into its rooms.
func (s *Socket) enter() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != stateAuth {
		return ErrSocketClosed
	}
	s.state = stateConnecting
	s.nsp.add(s)
	s.nsp.adapter.AddAll(s.id, append([]Room{s.id}, s.early...))
	s.early = nil
	return nil
}

// open queues the CONNECT packet, then what was sent before it, and starts the worker.
func (s *Socket) open() error {
	data, _ := json.Marshal(struct {
		SID string `json:"sid"`
	}{string(s.id)})
	g, err := encodeGroup(parser.Packet{Type: parser.Connect, Namespace: s.nsp.name, Data: data}, s.nsp.srv.limits)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if s.state != stateConnecting || !s.ses.add(s) {
		s.mu.Unlock()
		return ErrSocketClosed
	}
	for _, g := range append([]group{g}, s.held...) {
		if err = s.ses.out.push(g); err != nil {
			break // the session closes, and its reader ends this socket
		}
	}
	s.held = nil
	s.state = stateOpen
	s.opened = time.Now()
	s.nsp.srv.workers.Add(1) // the CONNECT task is still counted
	s.mu.Unlock()
	go s.work()
	_ = s.ses.checkOverflow(err, s.info())
	return nil
}

// handlerContext is the context of a callback: it is done when the socket's context is
// and carries the values of the context a Start hook returned.
type handlerContext struct {
	context.Context
	values context.Context
}

func (c handlerContext) Value(key any) any { return c.values.Value(key) }

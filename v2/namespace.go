package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// Namespace is a Socket.IO namespace. Server.Namespace is the only call that
// creates one. Its methods are safe for concurrent use.
type Namespace struct {
	name    string
	srv     *Server
	adapter Adapter // set before the namespace is registered

	mu           sync.RWMutex
	middleware   []Middleware
	handlers     map[string]handler
	raw          RawHandler
	onConnect    func(context.Context, *Socket) error
	onDisconnect func(context.Context, *Socket, string)
	sockets      map[SocketID]*Socket // those the middleware accepted
}

func newNamespace(srv *Server, name string) *Namespace {
	return &Namespace{name: name, srv: srv, handlers: make(map[string]handler), sockets: make(map[SocketID]*Socket)}
}

var (
	errNilHandler        = errors.New("socketio: nil handler")
	errAlreadyRegistered = errors.New("socketio: a handler is already registered")
)

// register runs f under the lock unless shutdown has begun.
func (n *Namespace) register(f func() error) error {
	if n == nil || n.srv == nil {
		return ErrNamespaceClosed
	}
	n.srv.mu.Lock()
	closing := n.srv.closing
	n.srv.mu.Unlock()
	if closing {
		return ErrNamespaceClosed
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return f()
}

func (n *Namespace) handle(name string, h handler) error {
	return n.register(func() error {
		if _, dup := n.handlers[name]; dup {
			return errAlreadyRegistered
		}
		n.handlers[name] = h
		return nil
	})
}

func (n *Namespace) handler(name string) (handler, RawHandler) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.handlers[name], n.raw
}

func (n *Namespace) disconnected() func(context.Context, *Socket, string) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.onDisconnect
}

func (n *Namespace) add(s *Socket) {
	n.mu.Lock()
	n.sockets[s.id] = s
	n.mu.Unlock()
}

func (n *Namespace) remove(s *Socket) {
	n.mu.Lock()
	delete(n.sockets, s.id)
	n.mu.Unlock()
}

func (n *Namespace) socket(sid SocketID) *Socket {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.sockets[sid]
}

// admit runs the middleware in registration order, puts the socket into its rooms and
// runs OnConnect.
func (n *Namespace) admit(ctx context.Context, s *Socket, auth json.RawMessage) error {
	n.mu.RLock()
	middleware, onConnect := n.middleware[:len(n.middleware):len(n.middleware)], n.onConnect
	n.mu.RUnlock()
	for _, m := range middleware {
		if err := m(ctx, s, auth); err != nil {
			return err
		}
	}
	if err := s.enter(); err != nil {
		return err
	}
	if onConnect == nil {
		return nil
	}
	return onConnect(ctx, s)
}

// Name returns the namespace name, or "" for a nil Namespace.
func (n *Namespace) Name() string {
	if n == nil {
		return ""
	}
	return n.name
}

// Middleware authenticates a socket before the namespace accepts it. It receives
// the raw credentials of the CONNECT packet.
type Middleware func(context.Context, *Socket, json.RawMessage) error

// Auth adapts a typed credentials handler to a Middleware without reflecting over
// the handler. A client that sends no credentials gives the zero T; credentials that do
// not decode into T are rejected without calling h.
func Auth[T any](h func(context.Context, *Socket, T) error) Middleware {
	return func(ctx context.Context, s *Socket, raw json.RawMessage) error {
		if h == nil {
			return errNilHandler
		}
		var credentials T
		if len(raw) > 0 && json.Unmarshal(raw, &credentials) != nil {
			return errors.New("invalid credentials")
		}
		return h(ctx, s, credentials)
	}
}

// Use adds middleware to the namespace, for the sockets that connect from now on. A
// rejection is sent to the client as CONNECT_ERROR with the text of the error.
func (n *Namespace) Use(m Middleware) error {
	if m == nil {
		return errNilHandler
	}
	return n.register(func() error {
		n.middleware = append(n.middleware, m)
		return nil
	})
}

// OnRaw registers the raw event handler of the namespace. It receives the events that no
// descriptor handles. A second registration returns an error.
func (n *Namespace) OnRaw(h RawHandler) error {
	if h == nil {
		return errNilHandler
	}
	return n.register(func() error {
		if n.raw != nil {
			return errAlreadyRegistered
		}
		n.raw = h
		return nil
	})
}

// OnConnect registers the function that runs after the middleware accepted a socket and
// before the client learns that it is connected. The socket is already in the room named
// by its ID, and what is sent to it waits behind the CONNECT packet. An error rejects the
// socket as a middleware does. ctx ends with Options.ConnectTimeout or when f returns;
// Socket.Context lasts as long as the socket. A second registration returns an error.
func (n *Namespace) OnConnect(f func(ctx context.Context, s *Socket) error) error {
	if f == nil {
		return errNilHandler
	}
	return n.register(func() error {
		if n.onConnect != nil {
			return errAlreadyRegistered
		}
		n.onConnect = f
		return nil
	})
}

// OnDisconnect registers the function that runs once for every connected socket that
// ends, after its running handler returned. ctx carries the values of Socket.Context and
// is not cancelled. The socket has left its rooms. A second registration returns an
// error.
func (n *Namespace) OnDisconnect(f func(ctx context.Context, s *Socket, reason string)) error {
	if f == nil {
		return errNilHandler
	}
	return n.register(func() error {
		if n.onDisconnect != nil {
			return errAlreadyRegistered
		}
		n.onDisconnect = f
		return nil
	})
}

// BroadcastResult reports what a broadcast achieved: LocalRecipients counts
// successful local enqueues after room union, deduplication and exclusions, and
// Published records that the broker accepted the publication. Neither implies
// remote delivery or a client acknowledgement.
type BroadcastResult struct {
	LocalRecipients int
	Published       bool
}

// BroadcastOperator is an immutable selection builder: every method returns a
// modified copy and none performs I/O. Rooms are the union of the To rooms; an empty
// selection means every socket of the namespace.
type BroadcastOperator struct {
	nsp    *Namespace
	rooms  []Room
	except []Room
	local  bool
}

// To selects the sockets in any of rooms.
func (n *Namespace) To(rooms ...Room) BroadcastOperator {
	return BroadcastOperator{nsp: n, rooms: append([]Room(nil), rooms...)}
}

// Except excludes the sockets in any of rooms, including the automatic room named by
// a socket ID.
func (b BroadcastOperator) Except(rooms ...Room) BroadcastOperator {
	b.except = append(append([]Room(nil), b.except...), rooms...)
	return b
}

// Local restricts the broadcast to this server; a local broadcast never publishes.
func (b BroadcastOperator) Local() BroadcastOperator {
	b.local = true
	return b
}

// broadcast sends the event called name through the adapter.
func (b BroadcastOperator) broadcast(ctx context.Context, name string, p parser.Packet) (BroadcastResult, error) {
	n := b.nsp
	p.Namespace = n.name
	info := BroadcastInfo{Namespace: n.name, Event: name, Rooms: b.rooms, Except: b.except, Local: b.local}
	ctx = n.srv.hooks.BroadcastStart(ctx, info)
	res, err := n.adapter.Broadcast(ctx, p, BroadcastOptions{
		Rooms: b.rooms, Except: b.except, Flags: BroadcastFlags{Local: b.local},
	})
	n.srv.hooks.BroadcastEnd(ctx, info, res, err)
	return res, err
}

// Hooks returns the observer hooks of the server that owns the namespace, for
// adapters in other modules: a copy with every field that the server fires set, so an
// adapter calls them without a test. It is nil for a Namespace without a server.
func (n *Namespace) Hooks() *Hooks {
	if n == nil || n.srv == nil {
		return nil
	}
	h := *n.srv.hooks
	return &h
}

// LocalSockets returns the seam an adapter uses to reach the sockets of this server,
// for adapters in other modules. It is nil for a Namespace without a server.
func (n *Namespace) LocalSockets() LocalSockets {
	if n == nil || n.srv == nil {
		return nil
	}
	return localSockets{n}
}

// Logger returns the instance logger of the server that owns the namespace, for
// adapter and contrib diagnostics. It is nil for a Namespace without a server.
func (n *Namespace) Logger() *slog.Logger {
	if n == nil || n.srv == nil {
		return nil
	}
	return n.srv.log
}

type localSockets struct{ n *Namespace }

func (l localSockets) Deliver(_ context.Context, sid SocketID, p parser.Packet) error {
	s := l.n.socket(sid)
	if s == nil {
		return ErrSocketClosed
	}
	return s.sendPacket(p)
}

// Snapshot returns the handshake members headers, address, url, query and issued; time,
// xdomain, secure and Data are left to roadmap 2.3S.
func (l localSockets) Snapshot(sid SocketID) (RemoteSocket, bool) {
	s := l.n.socket(sid)
	if s == nil {
		return RemoteSocket{}, false
	}
	u := s.ses.conn.URL()
	raw, err := json.Marshal(struct {
		Headers map[string]string   `json:"headers"`
		Address string              `json:"address"`
		URL     string              `json:"url"`
		Query   map[string][]string `json:"query"`
		Issued  int64               `json:"issued"`
	}{flatten(s.ses.conn.RemoteHeader()), s.ses.address, u.RequestURI(), u.Query(), s.ses.started.UnixMilli()})
	if err == nil {
		raw, err = RedactHandshake(raw)
	}
	if err != nil {
		l.n.srv.log.Warn("socketio: unhandled error", "sid", s.ses.conn.ID(), "nsp", l.n.name, "err", err)
		raw = nil
	}
	return RemoteSocket{ID: sid, Rooms: l.n.adapter.SocketRooms(sid), Handshake: raw}, true
}

func flatten(h http.Header) map[string]string {
	out := make(map[string]string, len(h))
	for k, v := range h {
		out[strings.ToLower(k)] = strings.Join(v, ", ")
	}
	return out
}

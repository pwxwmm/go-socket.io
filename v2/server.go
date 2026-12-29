// Package socketio is the v2 API of a Socket.IO server for Go: the typed event
// descriptors, the Server, Namespace and Socket model, the Adapter contract, the
// observer hooks and the options.
//
// The runtime is being added by the stages listed in docs/ROADMAP.md (2.1 to 2.4). A
// Server creates namespaces, owns their adapters and shuts both down. It accepts no
// client yet: every operation that would register a handler, authenticate, connect,
// send, acknowledge or join a room returns ErrNotImplemented. The v1 server, with the
// reflection based API, is the repository-root module
// github.com/sshaplygin/go-socket.io.
package socketio

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
)

// Server owns the namespaces and their adapters. NewServer creates one; a nil or zero
// Server serves nothing and behaves as a server that was shut down: Namespace returns
// ErrNamespaceClosed, Shutdown and Close return nil. The methods are safe for concurrent
// use.
type Server struct {
	opts Options // normalized, Adapter set

	ctx    context.Context // of adapter factories; cancelled when shutdown begins
	cancel context.CancelFunc

	mu         sync.Mutex
	closing    bool
	namespaces map[string]*creation // nil only in the zero Server
	closeErrs  []error              // of Adapter.Close
	running    int                  // creations in progress; grows only while closing is false
	idle       chan struct{}        // closed once closing is set and running is 0

	teardown sync.Once
}

// creation is a namespace being created or, once ready is closed, its outcome: nsp when
// it is registered, else err. nsp is written under Server.mu, err before ready is closed.
type creation struct {
	ready chan struct{}
	nsp   *Namespace
	err   error
}

// NewServer validates opts and returns a server. It creates no namespace, "/"
// included: a CONNECT to a namespace the application has not created with
// Server.Namespace is unknown. The caller ends the server with Shutdown or Close.
func NewServer(opts Options) (*Server, error) {
	o, err := opts.Normalize()
	if err != nil {
		return nil, err
	}
	if o.Adapter == nil {
		o.Adapter = memoryAdapterFactory
	}
	s := &Server{opts: o, namespaces: make(map[string]*creation), idle: make(chan struct{})}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	return s, nil
}

// Namespace is the creating call. It returns the namespace called name, creating it with
// Options.Adapter on first use. "" is "/", and a name without the leading slash gets one.
//
// A registered namespace is returned whatever the state of ctx. A creation in progress is
// waited for, so concurrent calls for one name call the factory once and get the same
// namespace. When the factory fails, the error wraps its error and names the namespace,
// nothing is registered and a later call tries again.
//
// ctx bounds only the caller's wait: when it ends first, the call returns ctx.Err(), the
// creation goes on and its namespace is registered for a later call. A ctx that has
// already ended starts no creation.
//
// Once Shutdown or Close has begun, a call returns an error that matches
// ErrNamespaceClosed, also for a registered namespace, and ctx.Err() too when ctx has
// ended. A creation in progress at that moment registers nothing: the server closes the
// adapter the factory returns before the waiting calls return, and an error the factory
// returns instead is matched as well. The ordering rules are in docs/ROADMAP.md, section
// 2.2 (Readiness).
func (s *Server) Namespace(ctx context.Context, name string) (*Namespace, error) {
	if s == nil || s.namespaces == nil {
		return nil, ErrNamespaceClosed
	}
	if !strings.HasPrefix(name, "/") {
		name = "/" + name
	}
	ended := ctx.Err()
	c := s.creation(name, ended == nil)
	if c == nil {
		return nil, s.refusal(ctx, ended)
	}
	select {
	case <-c.ready: // first alone: a registered namespace is returned even if ctx has ended
	default:
		select {
		case <-c.ready:
		case <-ctx.Done():
			return nil, s.refusal(ctx, ctx.Err())
		}
	}
	if c.err != nil {
		return nil, s.refusal(ctx, c.err)
	}
	return c.nsp, nil
}

// creation returns the creation of the namespace called name, starting it when there is
// none and start is set. It returns nil once shutdown has begun, or when there is none.
func (s *Server) creation(name string, start bool) *creation {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return nil
	}
	c := s.namespaces[name]
	if c == nil && start {
		c = &creation{ready: make(chan struct{})}
		s.namespaces[name] = c
		s.running++
		go s.create(c, name)
	}
	return c
}

// refusal completes err, the reason why Namespace returns no namespace: once shutdown has
// begun the result also matches ErrNamespaceClosed, and ctx.Err() when ctx has ended.
func (s *Server) refusal(ctx context.Context, err error) error {
	if !s.ending() {
		return err
	}
	if !errors.Is(err, ErrNamespaceClosed) {
		err = errors.Join(ErrNamespaceClosed, err)
	}
	if ended := ctx.Err(); ended != nil && !errors.Is(err, ended) {
		err = errors.Join(err, ended)
	}
	return err
}

// ending reports whether shutdown has begun.
func (s *Server) ending() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closing
}

// create calls the adapter factory and settles c with its result. It does not call the
// factory when shutdown began first.
func (s *Server) create(c *creation, name string) {
	n := &Namespace{name: name, local: noSockets{}}
	var adapter Adapter
	var err error
	// Deferred, because a factory that ends its goroutine does not return here.
	defer func() { s.settle(c, n, adapter, err) }()
	if s.ending() {
		return
	}
	err = errors.New("the adapter factory ended its goroutine")
	adapter, err = s.opts.Adapter(s.ctx, n)
	if err == nil && adapter == nil {
		err = errors.New("the adapter factory returned no adapter")
	}
}

// settle ends the creation c of n with the result of the factory. Whether the adapter is
// registered or closed is decided under the lock that sets closing, so exactly one of
// settle and finish closes it. The creation stops counting as running in the step that
// wakes its callers, so a caller that then calls Shutdown finds it complete. The Error
// method of err is code of the application and runs before the lock is taken.
func (s *Server) settle(c *creation, n *Namespace, adapter Adapter, err error) {
	var failed error
	if err != nil {
		failed = fmt.Errorf("socketio: namespace %q: %w", n.name, err)
	}
	s.mu.Lock()
	switch {
	case s.closing:
		s.mu.Unlock()
		c.err = s.discard(n.name, adapter, err)
		s.mu.Lock()
	case failed != nil:
		c.err = failed
		delete(s.namespaces, n.name)
	default:
		n.adapter = adapter
		c.nsp = n
	}
	close(c.ready)
	s.running--
	if s.closing && s.running == 0 {
		close(s.idle)
	}
	s.mu.Unlock()
}

// discard closes the adapter of a creation that shutdown overtook and returns the error of
// that creation. adapter and err are nil when the factory was not called.
func (s *Server) discard(name string, adapter Adapter, err error) error {
	if err != nil {
		return fmt.Errorf("socketio: namespace %q: %w: %w", name, ErrNamespaceClosed, err)
	}
	if adapter != nil {
		s.closeAdapter(name, adapter)
	}
	return fmt.Errorf("socketio: namespace %q: %w", name, ErrNamespaceClosed)
}

// begin marks the start of shutdown and then cancels the context of the adapter factories,
// so that a factory that sees the cancellation finds closing set when it returns.
func (s *Server) begin() {
	s.mu.Lock()
	if !s.closing {
		s.closing = true
		if s.running == 0 {
			close(s.idle)
		}
	}
	s.mu.Unlock()
	s.cancel()
}

// Shutdown ends the server: Namespace returns no namespace from then on. It cancels the
// context of the adapter factories that are running, waits for them until ctx ends and
// then closes the adapters of the registered namespaces. When ctx ends first, it closes
// those adapters without waiting further and returns an error matching ctx.Err(); a
// factory that returns later still has its adapter closed. When no factory is running, a ctx
// that has ended is not an error, on a repeated call either.
//
// The error also carries the errors of the Adapter.Close calls that have returned. ctx
// does not bound Adapter.Close. Shutdown is idempotent, may be called together with Close
// and closes each adapter once.
//
// The server has no sessions yet, so Shutdown drains nothing.
func (s *Server) Shutdown(ctx context.Context) error {
	if s == nil || s.namespaces == nil {
		return nil
	}
	s.begin()
	err := s.wait(ctx)
	return errors.Join(err, s.finish())
}

// Close ends the server as Shutdown does, but does not wait for adapter factories that
// are running: their context is cancelled, and an adapter one of them returns later is
// closed then. It returns the errors of the Adapter.Close calls that have returned and is
// idempotent.
func (s *Server) Close() error {
	if s == nil || s.namespaces == nil {
		return nil
	}
	s.begin()
	return s.finish()
}

// finish closes the adapters of the registered namespaces once. begin precedes it, so no
// namespace is registered after it has read them.
func (s *Server) finish() error {
	s.teardown.Do(func() {
		var open []*Namespace
		s.mu.Lock()
		for _, c := range s.namespaces {
			if c.nsp != nil {
				open = append(open, c.nsp)
			}
		}
		s.mu.Unlock()
		for _, n := range open {
			s.closeAdapter(n.name, n.adapter)
		}
	})
	s.mu.Lock()
	defer s.mu.Unlock()
	return errors.Join(s.closeErrs...)
}

// closeAdapter closes the adapter of the namespace called name and keeps its error for
// Shutdown and Close. The Error method of that error is code of the application and runs
// before the lock is taken.
func (s *Server) closeAdapter(name string, a Adapter) {
	err := a.Close()
	if err == nil {
		return
	}
	err = fmt.Errorf("socketio: namespace %q: close adapter: %w", name, err)
	s.mu.Lock()
	s.closeErrs = append(s.closeErrs, err)
	s.mu.Unlock()
}

// wait waits until no creation is running or ctx ends. begin precedes it. An ended ctx is an
// error only while a creation is running, whichever of the two the select sees.
func (s *Server) wait(ctx context.Context) error {
	select {
	case <-s.idle:
		return nil
	default:
	}
	select {
	case <-s.idle:
		return nil
	case <-ctx.Done():
	}
	select {
	case <-s.idle:
		return nil
	default:
		return ctx.Err()
	}
}

var _ http.Handler = (*Server)(nil)

// ServeHTTP implements http.Handler: the Engine.IO endpoint of the server (roadmap
// 2.1, with the Socket.IO layer from 2.3S). It is not implemented yet: it answers 501 Not
// Implemented and reads nothing from the request.
func (*Server) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	http.Error(w, ErrNotImplemented.Error(), http.StatusNotImplemented)
}

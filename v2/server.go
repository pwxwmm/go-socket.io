// Package socketio is a Socket.IO server for Go: typed event descriptors, the Server,
// Namespace and Socket model, the Adapter contract, the observer hooks and the options.
// It speaks Socket.IO protocol v5 over Engine.IO protocol v4.
//
// The runtime is a proof of concept. It covers CONNECT, events, acknowledgements,
// rooms, broadcasts, disconnection and shutdown, and fires the hooks a tracer needs.
// What is declared without behaviour says so in its documentation: HandleClient,
// ChainHooks and LoggingHooks. The v1 server, with the reflection based API, is the
// repository-root module github.com/sshaplygin/go-socket.io.
package socketio

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/logger"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// Server owns the namespaces and the Engine.IO sessions. NewServer creates one; the
// zero value serves nothing.
type Server struct {
	opts   Options
	limits parser.Limits
	hooks  *Hooks // every fired field set
	log    *slog.Logger
	engine *engineio.Server

	ctx    context.Context // of adapter factories; cancelled when shutdown begins
	cancel context.CancelFunc

	mu         sync.Mutex
	closing    bool
	namespaces map[string]*creation
	sessions   map[*session]struct{}

	workers  sync.WaitGroup // socket workers and CONNECT tasks
	running  sync.WaitGroup // sessions and the accept loop
	teardown sync.Once
	closeErr error
}

// creation is a namespace being created or, once ready is closed, its outcome.
type creation struct {
	ready chan struct{}
	nsp   *Namespace
	err   error
}

// NewServer validates opts and returns a server. It creates no namespace, "/"
// included: a CONNECT to a namespace the application has not created with
// Server.Namespace is unknown.
func NewServer(opts Options) (*Server, error) {
	o, err := opts.Normalize()
	if err != nil {
		return nil, err
	}
	if o.Adapter == nil {
		o.Adapter = memoryAdapterFactory
	}
	log := o.Logger
	if log == nil {
		log = o.Engine.Logger
	}
	engineOpts := o.Engine
	engineOpts.Logger = log
	s := &Server{
		opts: o,
		limits: parser.Limits{
			MaxEventBytes: o.MaxEventBytes, MaxAttachments: o.MaxAttachments, AttachmentTimeout: o.AttachmentTimeout,
		},
		hooks:      o.Hooks.withDefaults(),
		log:        logger.Wrap(log),
		engine:     engineio.NewServer(&engineOpts),
		namespaces: make(map[string]*creation),
		sessions:   make(map[*session]struct{}),
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.running.Add(1)
	go s.accept()
	return s, nil
}

func (s *Server) accept() {
	defer s.running.Done()
	for {
		conn, err := s.engine.Accept()
		if err != nil {
			return
		}
		ses := newSession(s, conn)
		if !s.track(ses) {
			ses.close(reasonShutdown)
			s.engine.Remove(conn.ID())
			continue
		}
		go ses.write()
		go ses.read()
	}
}

// track registers ses and counts its two goroutines, unless shutdown has begun.
func (s *Server) track(ses *session) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	s.sessions[ses] = struct{}{}
	s.running.Add(2)
	return true
}

func (s *Server) forget(ses *session) {
	s.mu.Lock()
	delete(s.sessions, ses)
	s.mu.Unlock()
	s.engine.Remove(ses.conn.ID())
}

// work counts one socket worker or CONNECT task, unless shutdown has begun.
func (s *Server) work() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	s.workers.Add(1)
	return true
}

// Namespace is the creating call. It returns the namespace called name, creating it
// with Options.Adapter on first use. Once shutdown has begun it returns an error
// matching ErrNamespaceClosed; a registered namespace is returned without calling the
// factory; a creation in progress is waited for; ctx bounds only the caller's wait,
// not the creation. "" is "/", and a name without the leading slash gets one. The
// ordering rules are in docs/ROADMAP.md, section 2.2 (Readiness).
func (s *Server) Namespace(ctx context.Context, name string) (*Namespace, error) {
	if s == nil || s.engine == nil {
		return nil, ErrNamespaceClosed
	}
	if !strings.HasPrefix(name, "/") {
		name = "/" + name
	}
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return nil, errors.Join(ErrNamespaceClosed, ctx.Err())
	}
	c := s.namespaces[name]
	if c == nil {
		if err := ctx.Err(); err != nil {
			s.mu.Unlock()
			return nil, err
		}
		c = &creation{ready: make(chan struct{})}
		s.namespaces[name] = c
		s.workers.Add(1)
		go s.create(c, name)
	}
	s.mu.Unlock()

	select {
	case <-c.ready:
		return c.nsp, c.err
	default:
	}
	select {
	case <-c.ready:
		return c.nsp, c.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *Server) create(c *creation, name string) {
	defer s.workers.Done()
	n := newNamespace(s, name)
	adapter, err := s.opts.Adapter(s.ctx, n)
	if err == nil && adapter == nil {
		err = errors.New("the factory returned no adapter")
	}

	s.mu.Lock()
	closing := s.closing
	switch {
	case closing:
		c.err = errors.Join(ErrNamespaceClosed, err)
	case err != nil:
		c.err = fmt.Errorf("socketio: namespace %q: %w", name, err)
	default:
		n.adapter = adapter
		c.nsp = n
	}
	if c.err != nil {
		delete(s.namespaces, name)
	}
	s.mu.Unlock()
	if closing && err == nil {
		if cerr := adapter.Close(); cerr != nil {
			s.log.Warn("socketio: adapter close failed", "nsp", name, "err", cerr)
		}
	}
	close(c.ready)
}

// lookup returns the registered namespace called name, or nil.
func (s *Server) lookup(name string) *Namespace {
	s.mu.Lock()
	c := s.namespaces[name]
	s.mu.Unlock()
	if c == nil {
		return nil
	}
	select {
	case <-c.ready:
		return c.nsp
	default:
		return nil
	}
}

// begin marks the start of shutdown and returns the open sessions.
func (s *Server) begin() []*session {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closing = true
	s.cancel()
	open := make([]*session, 0, len(s.sessions))
	for ses := range s.sessions {
		open = append(open, ses)
	}
	return open
}

// Shutdown rejects new handshakes and events, ends every socket with its context, waits
// for the handlers and disconnect callbacks that are running, drains the queued outbound
// messages and then closes transports and owned adapters. When ctx ends first it closes
// them at once and returns the error of ctx; a handler that ignores its context keeps
// running. It is idempotent.
func (s *Server) Shutdown(ctx context.Context) error {
	if s == nil || s.engine == nil {
		return nil
	}
	open := s.begin()
	for _, ses := range open {
		ses.endSockets(reasonShutdown)
	}
	err := wait(ctx, &s.workers)
	for _, ses := range open {
		if err == nil {
			err = ses.out.drained(ctx)
		}
		ses.close(reasonShutdown)
	}
	return errors.Join(err, s.finish(ctx))
}

// Close aborts immediately without draining: it ends every socket, closes transports
// and owned adapters and does not wait for handlers. It is idempotent.
func (s *Server) Close() error {
	if s == nil || s.engine == nil {
		return nil
	}
	for _, ses := range s.begin() {
		ses.close(reasonShutdown)
	}
	return s.finish(nil)
}

// finish closes the Engine.IO server and the adapters once. With a ctx it waits for the
// goroutines of the sessions until ctx ends.
func (s *Server) finish(ctx context.Context) error {
	s.teardown.Do(func() {
		errs := []error{s.engine.Close()}
		s.mu.Lock()
		var adapters []Adapter
		for _, c := range s.namespaces {
			if c.nsp != nil {
				adapters = append(adapters, c.nsp.adapter)
			}
		}
		s.mu.Unlock()
		for _, a := range adapters {
			errs = append(errs, a.Close())
		}
		s.closeErr = errors.Join(errs...)
	})
	if ctx == nil {
		return s.closeErr
	}
	return errors.Join(s.closeErr, wait(ctx, &s.running))
}

func wait(ctx context.Context, wg *sync.WaitGroup) error {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

var _ http.Handler = (*Server)(nil)

// ServeHTTP implements http.Handler: the Engine.IO endpoint of the server. Once shutdown
// has begun a request that would open a session is answered 503; requests of open
// sessions are served, so that polling clients receive what is still queued.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s == nil || s.engine == nil {
		http.Error(w, "socketio: the server was not created with NewServer", http.StatusServiceUnavailable)
		return
	}
	if r.URL.Query().Get("sid") == "" && r.Method != http.MethodOptions {
		s.mu.Lock()
		closing := s.closing
		s.mu.Unlock()
		if closing {
			http.Error(w, "server shutting down", http.StatusServiceUnavailable)
			return
		}
	}
	s.engine.ServeHTTP(w, r)
}

package session

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

// hookHandler is a log handler that calls onRecord for each record and onWith for each
// WithAttrs, as application code can.
type hookHandler struct {
	mu       *sync.Mutex
	msgs     *[]string
	onRecord func(msg string)
	onWith   func()
}

func (h *hookHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *hookHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	*h.msgs = append(*h.msgs, r.Message)
	h.mu.Unlock()
	h.onRecord(r.Message)
	return nil
}
func (h *hookHandler) WithAttrs([]slog.Attr) slog.Handler { h.onWith(); return h }
func (h *hookHandler) WithGroup(string) slog.Handler      { return h }

func (h *hookHandler) records() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), *h.msgs...)
}

func newHookHandler() *hookHandler {
	return &hookHandler{mu: new(sync.Mutex), msgs: new([]string), onRecord: func(string) {}, onWith: func() {}}
}

// returns fails the test when f does not return in time.
func returns(t *testing.T, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); f() }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not return", what)
	}
}

// TestInstanceLoggerOpenRecord closes a session while its open record is written, from the
// handler itself and from another goroutine that the handler waits for. Neither blocks, and
// the close record follows the open record.
func TestInstanceLoggerOpenRecord(t *testing.T) {
	for _, tc := range []struct {
		name  string
		close func(s *Session)
	}{
		{"handler", func(s *Session) { _ = s.Close() }},
		{"other goroutine", func(s *Session) {
			done := make(chan struct{})
			go func() { defer close(done); _ = s.Close() }()
			<-done
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var s *Session
			h := newHookHandler()
			h.onRecord = func(msg string) {
				if msg == "engineio: session open" {
					tc.close(s)
				}
			}
			s, err := New(newPeerConn(), "sid1", "websocket", transport.ConnParameters{PingInterval: time.Hour, PingTimeout: time.Hour}, slog.New(h))
			require.NoError(t, err)
			returns(t, "InitSession", func() { _ = s.InitSession() })
			require.Equal(t, []string{"engineio: session open", "engineio: session close"}, h.records())
			require.Equal(t, "forced close", s.CloseReason())
			require.False(t, s.pingTimer.Stop(), "the heartbeat still runs")
		})
	}
}

// TestInstanceLoggerSwitch: the handler that derives the logger of the new transport can call
// the session: it runs without its lock.
func TestInstanceLoggerSwitch(t *testing.T) {
	h := newHookHandler()
	s, err := New(newPeerConn(), "sid1", "polling", transport.ConnParameters{PingInterval: time.Hour, PingTimeout: time.Hour}, slog.New(h))
	require.NoError(t, err)
	defer func() { _ = s.Close() }()
	h.onWith = func() { _ = s.Transport() }
	returns(t, "switchTransport", func() { _ = s.switchTransport("websocket", newPeerConn()) })
	require.Equal(t, "websocket", s.Transport())
}

// quietConn is a connection that accepts every packet and allocates nothing.
type quietConn struct{ failingConn }

func (quietConn) NextWriter(frame.Type, packet.Type) (io.WriteCloser, error) {
	return quietWriter{}, nil
}

type quietWriter struct{}

func (quietWriter) Write(p []byte) (int, error) { return len(p), nil }
func (quietWriter) Close() error                { return nil }

func newDisabledSession(tb testing.TB) *Session {
	log := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	s, err := New(quietConn{}, "sid1", "websocket", transport.ConnParameters{PingInterval: time.Hour, PingTimeout: time.Hour}, log)
	if err != nil {
		tb.Fatal(err)
	}
	return s
}

// TestInstanceLoggerDisabledNoAlloc: a close record and the record of a failure cost no
// allocation while their level is off.
func TestInstanceLoggerDisabledNoAlloc(t *testing.T) {
	s := newDisabledSession(t)
	s.observe(reasonTransportError, errWriteFailed)
	require.Zero(t, testing.AllocsPerRun(100, s.logClose))
	require.Zero(t, testing.AllocsPerRun(100, func() { s.logger().Debug("engineio: close reader failed", "err", errWriteFailed) }))
	require.NoError(t, s.Close())
}

// BenchmarkLogDisabled opens and closes a session whose logger has DEBUG, the level of its open
// and close records, off. The allocations are those of the session, its logger and its timer.
func BenchmarkLogDisabled(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		s := newDisabledSession(b)
		if err := s.InitSession(); err != nil {
			b.Fatal(err)
		}
		if err := s.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

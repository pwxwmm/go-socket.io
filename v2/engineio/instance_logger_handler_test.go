package engineio_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// serve serves a server with opts until the end of the test.
func serve(t *testing.T, opts *engineio.Options) *guardFixture {
	f := &guardFixture{srv: engineio.NewServer(opts)}
	ts := httptest.NewServer(f.srv)
	t.Cleanup(ts.Close)
	t.Cleanup(func() { _ = f.srv.Close() })
	f.url = ts.URL
	return f
}

// callback is a handler that calls f for each record; it is application code that can do
// anything. The calls of f for one goroutine nest when f itself makes the library log.
type callback func(msg string)

func (callback) Enabled(context.Context, slog.Level) bool { return true }
func (f callback) Handle(_ context.Context, r slog.Record) error {
	f(r.Message)
	return nil
}
func (f callback) WithAttrs([]slog.Attr) slog.Handler { return f }
func (f callback) WithGroup(string) slog.Handler      { return f }

// within fails the test when f does not return in time.
func within(t *testing.T, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); f() }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not return", what)
	}
}

// writeBoth writes a message to conn with NextWriter and, where the transport has it, one with
// WriteBatch.
func writeBoth(conn engineio.Conn) {
	if w, err := conn.NextWriter(frame.String); err == nil {
		_, _ = io.WriteString(w, "hi")
		_ = w.Close()
	}
	_, _ = conn.(engineio.BatchWriter).WriteBatch(func() []payload.Packet {
		return []payload.Packet{{Frame: frame.String, Type: packet.MESSAGE, Data: []byte("hi")}}
	})
}

// TestInstanceLoggerReentrant: a handler can write to the session whose record it handles and
// call each Close of it and of the server, in the open and in the close record.
func TestInstanceLoggerReentrant(t *testing.T) {
	for name, tr := range map[string]transport.Transport{"polling": polling.Default, "websocket": websocket.Default} {
		for _, in := range []string{"engineio: session open", "engineio: session close"} {
			t.Run(name+" "+in[len("engineio: "):], func(t *testing.T) {
				var srv *engineio.Server
				conns := make(chan engineio.Conn, 1) // the session, from ConnInitor on
				handled := make(chan struct{}, 8)
				srv = engineio.NewServer(&engineio.Options{
					ConnInitor: func(_ *http.Request, c engineio.Conn) { conns <- c },
					Logger: slog.New(callback(func(msg string) {
						if msg != in {
							return
						}
						c := <-conns
						conns <- c
						writeBoth(c)
						_ = c.(engineio.Lifecycle).CloseWithReason("handler")
						_ = c.Close()
						_ = srv.Close()
						writeBoth(c)
						handled <- struct{}{}
					})),
				})
				// Last cleanup: the polling peer writes the record of the poll that the closed
				// session refuses, to slog.Default, after its reader has returned.
				t.Cleanup(func() { logtest.Quiesce(t) })
				ts := httptest.NewServer(srv)
				t.Cleanup(ts.Close)
				peer := dialRaw(t, tr, ts.URL)
				go func() { // the peer polls
					for {
						_, _, r, err := peer.NextReader()
						if err != nil {
							return
						}
						_ = r.Close()
					}
				}()
				if in == "engineio: session close" {
					require.Eventually(t, func() bool { return engineio.ConnChanLen(srv) == 1 }, 5*time.Second, time.Millisecond)
					within(t, "Server.Close", func() { _ = srv.Close() })
				}
				within(t, "the handler", func() { <-handled })
				require.Eventually(t, func() bool { return srv.Count() == 0 }, 5*time.Second, time.Millisecond)
				require.Empty(t, handled, "one record")
			})
		}
	}
}

// TestInstanceLoggerServerClose: Server.Close has removed the sessions that Accept has not
// returned before a handler has their close record, so one that never returns leaves none.
func TestInstanceLoggerServerClose(t *testing.T) {
	var srv *engineio.Server
	counts := make(chan int, 1)
	srv = engineio.NewServer(&engineio.Options{Logger: slog.New(callback(func(msg string) {
		if msg == "engineio: session close" {
			counts <- srv.Count()
		}
	}))})
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	dialRaw(t, websocket.Default, ts.URL)
	require.Eventually(t, func() bool { return engineio.ConnChanLen(srv) == 1 }, 5*time.Second, time.Millisecond)
	require.NoError(t, srv.Close())
	require.Zero(t, <-counts)
}

// TestInstanceLoggerBlocked: a handler that blocks on a record of one session holds the
// goroutine that writes the record and nothing else. The connection of that session is
// closed, its methods return, and the server serves other sessions and closes.
func TestInstanceLoggerBlocked(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	first := make(chan struct{}, 1)
	first <- struct{}{}
	f := serve(t, &engineio.Options{Logger: slog.New(callback(func(msg string) {
		if msg != "engineio: session close" {
			return
		}
		select {
		case <-first:
			close(entered)
			<-release
		default:
		}
	}))})
	ws := dialRaw(t, websocket.Default, f.url)
	conn := f.accept(t)
	stuck := make(chan struct{})
	go func() { defer close(stuck); _ = conn.Close() }()
	<-entered

	within(t, "the session with the blocked record", func() {
		require.Error(t, readAll(conn))
		_ = conn.Close()
		_, _ = conn.NextWriter(frame.String)
		_ = conn.RemoteAddr()
		_, _, _, err := ws.NextReader()
		require.Error(t, err, "the peer sees the end")
	})
	within(t, "the server", func() {
		other := f.openPolling(t)
		require.NoError(t, other.Close())
		require.NoError(t, f.srv.Close())
	})
	close(release)
	<-stuck
}

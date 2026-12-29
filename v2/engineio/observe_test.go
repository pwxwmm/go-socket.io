package engineio

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestHandshakeAndSessionHooks checks that a request that opens a session has exactly one
// HandshakeEnd with its result, that a rejected request of a session has none, and that
// SessionOpen and SessionClose frame an open session with the values of the request.
func TestHandshakeAndSessionHooks(t *testing.T) {
	type key struct{}
	calls := make(chan string, 16)
	hooks := &Hooks{
		HandshakeStart: func(ctx context.Context, r *http.Request) context.Context {
			return context.WithValue(ctx, key{}, r.Header.Get("X-Value"))
		},
		HandshakeEnd: func(ctx context.Context, s SessionInfo, r HandshakeResult) {
			calls <- "handshake " + r.Result
		},
		RequestRejected: func(_ context.Context, _ *http.Request, reason string, _ error) { calls <- "rejected " + reason },
		SessionOpen: func(ctx context.Context, s SessionInfo) context.Context {
			calls <- "open " + s.Transport + " " + ctx.Value(key{}).(string)
			return ctx
		},
		SessionClose: func(ctx context.Context, _ SessionInfo, reason CloseReason, _ error, d time.Duration) {
			if ctx.Err() != nil || d <= 0 {
				reason = "bad call: " + reason
			}
			calls <- "close " + string(reason) + " " + ctx.Value(key{}).(string)
		},
	}
	srv := NewServer(&Options{Hooks: hooks, RequestChecker: func(r *http.Request) (http.Header, error) {
		if r.Header.Get("X-Value") == "deny" {
			return nil, errors.New("denied")
		}
		return nil, nil
	}})
	defer func() { require.NoError(t, srv.Close()) }()
	ts := httptest.NewServer(srv)
	defer ts.Close()
	get := func(query, value string) string {
		req, err := http.NewRequest(http.MethodGet, ts.URL+"/?"+query, nil)
		require.NoError(t, err)
		req.Header.Set("X-Value", value)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		b, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return string(b)
	}
	expect := func(want ...string) {
		t.Helper()
		for _, w := range want {
			select {
			case got := <-calls:
				require.Equal(t, w, got)
			case <-time.After(5 * time.Second):
				t.Fatalf("no call %q", w)
			}
		}
	}

	get("EIO=3&transport=polling", "")
	expect("rejected bad eio", "handshake bad_transport")
	get("EIO=4&transport=polling", "deny")
	expect("rejected checker", "handshake checker")
	get("EIO=4&transport=polling&sid=none", "")
	expect("rejected unknown sid")

	require.True(t, strings.HasPrefix(get("EIO=4&transport=polling", "v"), "0{"))
	expect("handshake ok", "open polling v")
	conn, err := srv.Accept()
	require.NoError(t, err)
	require.Equal(t, "v", conn.(interface{ LifetimeContext() context.Context }).LifetimeContext().Value(key{}))
	require.NoError(t, conn.Close())
	expect("close forced close v")
	require.Empty(t, calls)
}

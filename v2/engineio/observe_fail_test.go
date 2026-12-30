package engineio_test

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
)

// TestUncomparableContexts: contexts of a type that cannot be compared open a session, and their
// values reach it from a middleware, from HandshakeStart and from SessionOpen.
func TestUncomparableContexts(t *testing.T) {
	with := func(ctx context.Context, key opKey) context.Context {
		return mapContext{context.WithValue(ctx, key, true), nil}
	}
	middleware := func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h.ServeHTTP(w, r.WithContext(with(r.Context(), "middleware")))
		})
	}
	for name, hooks := range map[string]*engineio.Hooks{
		"no hooks":       nil,
		"HandshakeStart": {HandshakeStart: func(ctx context.Context, _ *http.Request) context.Context { return with(ctx, "HandshakeStart") }},
		"SessionOpen":    {SessionOpen: func(ctx context.Context, _ engineio.SessionInfo) context.Context { return with(ctx, "SessionOpen") }},
	} {
		t.Run(name, func(t *testing.T) {
			f := newGuardFixture(t, &engineio.Options{Hooks: hooks}, middleware)
			ctx := f.openPolling(t).(engineio.Lifecycle).LifetimeContext()
			require.Equal(t, true, ctx.Value(opKey("middleware")))
			if hooks != nil {
				require.Equal(t, true, ctx.Value(opKey(name)))
			}
		})
	}
}

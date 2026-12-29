package internal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
)

// errHandler keeps the attribute err of the last record, also one of With.
type errHandler struct{ err *any }

func (errHandler) Enabled(_ context.Context, l slog.Level) bool { return l >= slog.LevelInfo }
func (h errHandler) Handle(_ context.Context, r slog.Record) error {
	r.Attrs(h.keep)
	return nil
}
func (h errHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	for _, a := range attrs {
		h.keep(a)
	}
	return h
}
func (h errHandler) WithGroup(string) slog.Handler { return h }
func (h errHandler) keep(a slog.Attr) bool {
	if a.Key == "err" {
		*h.err = a.Value.Any()
	}
	return true
}

// nilPanics is an error whose Error method panics for a nil pointer. It panics explicitly: a
// nil dereference is a hardware exception on Windows, which can end the process there.
type nilPanics struct{ text string }

func (e *nilPanics) Error() string {
	if e == nil {
		panic("nilPanics: nil receiver")
	}
	return e.text
}

// TestClientLogger: an error in a record has no user information, query or fragment of a URL
// in its text, matches what the original matches, and does not lead to the original.
func TestClientLogger(t *testing.T) {
	var got any
	log := ClientLogger(slog.New(errHandler{&got}))
	require.Same(t, log, ClientLogger(log))
	require.False(t, log.Enabled(context.Background(), slog.LevelDebug), "the level is that of the handler")

	get := func(u string, err error) error { return &url.Error{Op: "Get", URL: u, Err: err} }
	refused := errors.New("dial tcp 127.0.0.1:1: connection refused")
	for _, tc := range []struct {
		err  error
		want string
	}{
		{refused, refused.Error()},
		{get("http://user:pw@host:1/engine.io/?EIO=4&token=x", refused), `Get "http://host:1/engine.io/": ` + refused.Error()},
		{fmt.Errorf("timeout: %w", get("http://host/#x", refused)), `timeout: Get "http://host/": ` + refused.Error()},
		{get(`http://host/?a="b c"`, refused), `Get "http://host/": ` + refused.Error()},
		{get("http://host/", errors.New(`failed to parse Location header "/x?token=%zz": bad`)), `Get "http://host/": failed to parse Location header "/x": bad`},
		{errors.New(`invalid proxy address "user:pw@host"`), `invalid proxy address "host"`},
		{errors.New("no quotes http://host/x?token=a b"), "no quotes http://host/x"},
	} {
		for name, write := range map[string]func(){
			"record": func() { log.Info("engineio: test", "err", tc.err) },
			"With":   func() { log.With("err", tc.err).Info("engineio: test") },
			"group":  func() { log.WithGroup("g").Info("engineio: test", "err", tc.err) },
		} {
			got = nil
			write()
			require.EqualError(t, got.(error), tc.want, name)
		}
	}

	log.Info("engineio: test", "err", get("http://host/?token=x", io.ErrUnexpectedEOF))
	require.ErrorIs(t, got.(error), io.ErrUnexpectedEOF)
	require.NoError(t, errors.Unwrap(got.(error)), "a handler that prints the chain finds the URL")

	var broken *nilPanics
	log.Info("engineio: test", "err", broken)
	require.Same(t, broken, got)
}

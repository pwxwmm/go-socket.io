package engineio

import (
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
)

func newDisabledServer() *Server {
	return NewServer(&Options{Logger: slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))})
}

var errRejected = errors.New("rejected")

// TestInstanceLoggerDisabledNoAlloc: the record of a rejected request costs no allocation while
// its level is off.
func TestInstanceLoggerDisabledNoAlloc(t *testing.T) {
	s := newDisabledServer()
	require.Zero(t, testing.AllocsPerRun(100, func() { s.reject("polling", "192.0.2.1:4000", "checker", errRejected) }))
}

// BenchmarkLogDisabled measures the record of a rejected request with its level off.
func BenchmarkLogDisabled(b *testing.B) {
	s := newDisabledServer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		s.reject("polling", "192.0.2.1:4000", "checker", errRejected)
	}
}

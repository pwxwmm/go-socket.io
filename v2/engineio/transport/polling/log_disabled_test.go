package polling

import (
	"io"
	"log/slog"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

// disableLog turns the level of slog.Default, where the fallback logger of a new connection
// writes, off until the end of the test.
func disableLog(tb testing.TB) {
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})))
	tb.Cleanup(func() { slog.SetDefault(prev) })
}

// TestInstanceLoggerDisabledNoAlloc: the record of a rejected poll costs no allocation while its
// level is off. Not parallel: it sets slog.Default.
func TestInstanceLoggerDisabledNoAlloc(t *testing.T) {
	disableLog(t)
	c, r := handshakeConn(), pollRequest(http.MethodGet)
	require.Zero(t, testing.AllocsPerRun(100, func() { c.rejected(r, "flush", slog.LevelWarn, errPollOverlap) }))
}

// BenchmarkLogDisabled measures the record of a rejected poll with its level off.
func BenchmarkLogDisabled(b *testing.B) {
	disableLog(b)
	c, r := handshakeConn(), pollRequest(http.MethodGet)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		c.rejected(r, "flush", slog.LevelWarn, errPollOverlap)
	}
}

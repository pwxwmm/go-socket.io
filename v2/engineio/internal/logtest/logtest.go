// Package logtest records log output for the tests of engineio and engineio/client.
// It imports no package of this repository, so in-package tests can use it.
package logtest

import (
	"context"
	"log"
	"log/slog"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// Recorder keeps each record as its message, level and attributes, including
// the attributes added through WithAttrs.
type Recorder struct {
	mu    *sync.Mutex
	recs  *[]map[string]string
	attrs []slog.Attr
}

// NewRecorder returns an empty Recorder.
func NewRecorder() *Recorder { return &Recorder{mu: new(sync.Mutex), recs: new([]map[string]string)} }

// Enabled reports true for every level.
func (h *Recorder) Enabled(context.Context, slog.Level) bool { return true }

// Handle records r.
func (h *Recorder) Handle(_ context.Context, r slog.Record) error {
	m := map[string]string{"msg": r.Message, "level": r.Level.String()}
	add := func(a slog.Attr) bool { m[a.Key] = a.Value.String(); return true }
	for _, a := range h.attrs {
		add(a)
	}
	r.Attrs(add)
	h.mu.Lock()
	defer h.mu.Unlock()
	*h.recs = append(*h.recs, m)
	return nil
}

// WithAttrs returns a Recorder that adds attrs to every record it handles.
func (h *Recorder) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := *h
	next.attrs = append(append([]slog.Attr{}, h.attrs...), attrs...)
	return &next
}

// WithGroup returns h: groups are not recorded.
func (h *Recorder) WithGroup(string) slog.Handler { return h }

// SetDefault makes h the default handler until Cleanup, which also restores the log
// package's output and flags that slog.SetDefault changes; not for parallel tests. It calls
// Quiesce first, so that h gets no record of an earlier test: a connection without a logger
// writes to the default handler of the time of the record.
func SetDefault(t *testing.T, h slog.Handler) {
	t.Helper()
	Quiesce(t)
	prev, prevOut, prevFlags := slog.Default(), log.Writer(), log.Flags()
	slog.SetDefault(slog.New(h))
	t.Cleanup(func() { slog.SetDefault(prev); log.SetOutput(prevOut); log.SetFlags(prevFlags) })
}

// Wait returns the records of msg once there is one: another goroutine than the one that a
// test follows can write a record.
func (h *Recorder) Wait(t testing.TB, msg string) []map[string]string {
	t.Helper()
	for start := time.Now(); time.Since(start) < 5*time.Second; time.Sleep(time.Millisecond) {
		if got := h.Find(msg); len(got) > 0 {
			return got
		}
	}
	t.Fatalf("no record %q in %v", msg, h.Find(""))
	return nil
}

// Find returns the records of msg, or all records if msg is empty.
func (h *Recorder) Find(msg string) (out []map[string]string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, m := range *h.recs {
		if msg == "" || m["msg"] == msg {
			out = append(out, m)
		}
	}
	return out
}

// testCode matches a stack frame of package testing, which the goroutine of a test, a
// benchmark or TestMain has.
var testCode = regexp.MustCompile(`(?m)^testing\.`)

// engineCode reports whether stack has a frame of an engineio package.
func engineCode(stack string) bool {
	const path = "go-socket.io/v2/engineio"
	return strings.Contains(stack, path+".") || strings.Contains(stack, path+"/")
}

// Quiesce waits until no goroutine runs code of an engineio package, except the goroutines of
// the tests themselves, and fails t when one still does after 5 seconds. A client that a test
// has closed can still be writing the record of its last request, after its methods have
// returned. A test calls Quiesce when it has closed what it started, or before it reads what
// only its own instances may write. Not for parallel tests.
func Quiesce(t testing.TB) {
	t.Helper()
	var left []string
	for start := time.Now(); ; time.Sleep(time.Millisecond) {
		if left = engineGoroutines(); len(left) == 0 {
			return
		}
		if time.Since(start) > 5*time.Second {
			break
		}
	}
	t.Fatalf("%d goroutines still run engineio code:\n%s", len(left), strings.Join(left, "\n\n"))
}

// engineGoroutines returns the stacks of the goroutines that run engineio code outside a test.
func engineGoroutines() (out []string) {
	buf := make([]byte, 1<<16)
	n := runtime.Stack(buf, true)
	for ; n == len(buf); n = runtime.Stack(buf, true) {
		buf = make([]byte, 2*len(buf))
	}
	for _, g := range strings.Split(string(buf[:n]), "\n\n") {
		if engineCode(g) && !testCode.MatchString(g) {
			out = append(out, g)
		}
	}
	return out
}

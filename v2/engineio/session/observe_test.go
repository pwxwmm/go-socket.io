package session

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// unobserved returns the hooks of a server without an observer, for a test to change.
func unobserved() *internal.SessionHooks {
	hooks := *noHooks
	return &hooks
}

// logged gives s hooks that write the open and the close record to h, as those of a server do.
func logged(s *Session, h slog.Handler) *Session {
	log := slog.New(h)
	hooks := unobserved()
	hooks.SessionOpen = func(ctx context.Context, _ internal.SessionInfo) context.Context {
		log.Debug("engineio: session open")
		return ctx
	}
	hooks.SessionClose = func(_ context.Context, _ internal.SessionInfo, reason string, err error, _ time.Duration) {
		if err != nil {
			log.Debug("engineio: session close", "reason", reason, "err", err)
			return
		}
		log.Debug("engineio: session close", "reason", reason)
	}
	s.hooks = hooks
	return s
}

// openObserved opens a session over conn with hooks, as a server does.
func openObserved(t *testing.T, conn transport.Conn, name string, interval, timeout time.Duration, hooks *internal.SessionHooks) *Session {
	t.Helper()
	s, err := New(conn, "sid1", name, transport.ConnParameters{PingInterval: interval, PingTimeout: timeout}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	r := httptest.NewRequest("GET", "/", nil)
	internal.Observe(s, hooks, internal.Handshake{Ctx: r.Context(), Request: r, Start: time.Now()})
	require.NoError(t, internal.Open(s, internal.Handshake{Ctx: r.Context(), Request: r, Start: time.Now()}))
	return s
}

// TestSessionOnePingAtATime: while the PING of the session is held by a hook, the timer starts no
// other one; the PING that is due then follows as soon as the hook returns. The PacketWrite of a PING
// waits for no other packet.
func TestSessionOnePingAtATime(t *testing.T) {
	var running, most, calls, written atomic.Int32
	release := make(chan struct{})
	hooks := unobserved()
	hooks.PingSent = func(context.Context, internal.SessionInfo) {
		most.Store(max(most.Load(), running.Add(1)))
		if calls.Add(1) == 1 {
			<-release
		}
		running.Add(-1)
	}
	hooks.WritesPackets = true
	hooks.PacketWrite = func(_ context.Context, _ internal.SessionInfo, p internal.PacketInfo) {
		if p.Type == packet.PING {
			written.Add(1)
		}
	}
	conn := newPeerConn()
	s := openObserved(t, conn, "websocket", 10*time.Millisecond, time.Minute, hooks)
	readUntilError(s)
	require.Equal(t, packet.OPEN, conn.receive(t).pt)
	require.Equal(t, packet.PING, conn.receive(t).pt)
	require.Eventually(t, func() bool { return written.Load() == 1 }, 5*time.Second, time.Millisecond, "no PacketWrite")
	conn.send(t, packet.PONG)
	require.Eventually(t, func() bool {
		s.upgradeLocker.RLock()
		defer s.upgradeLocker.RUnlock()
		return s.pingAgain
	}, 5*time.Second, time.Millisecond, "the timer has not fired")
	require.Empty(t, conn.out)
	close(release)
	require.Equal(t, packet.PING, conn.receive(t).pt)
	conn.send(t, packet.PONG)
	require.Equal(t, packet.PING, conn.receive(t).pt)
	require.Equal(t, int32(1), most.Load())
}

// TestSessionUnaskedPong: a PONG that answers no PING moves neither the heartbeat nor the read
// deadline and has no hook, and a second answer to a PING is such a PONG.
func TestSessionUnaskedPong(t *testing.T) {
	var pongs atomic.Int32
	hooks := unobserved()
	hooks.PongReceived = func(_ context.Context, _ internal.SessionInfo, rtt time.Duration) {
		if rtt >= 0 && rtt < time.Hour {
			pongs.Add(1)
		}
	}
	conn := newPeerConn()
	s := openObserved(t, conn, "websocket", time.Hour, time.Hour, hooks)
	readUntilError(s)
	conn.receive(t)
	before := conn.deadline.Load()
	conn.send(t, packet.PONG)
	conn.send(t, packet.NOOP) // the reader has finished the PONG
	require.Equal(t, before, conn.deadline.Load())
	require.Zero(t, pongs.Load())
	s.ping()
	conn.send(t, packet.PONG)
	conn.send(t, packet.PONG)
	conn.send(t, packet.NOOP)
	require.Equal(t, int32(1), pongs.Load())
}

// callLog keeps the packets that a hook gets, by their sizes, and the goroutine of each call.
type callLog struct {
	mu   sync.Mutex
	got  []int
	goid []string
}

func (l *callLog) add(n int) {
	buf := make([]byte, 64)
	id := string(bytes.Fields(buf[:runtime.Stack(buf, false)])[1])
	l.mu.Lock()
	l.got, l.goid = append(l.got, n), append(l.goid, id)
	l.mu.Unlock()
}

func (l *callLog) sizes() []int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.got)
}

// flowOf returns the flow of the packets that a session writes, whose hook is hook.
func flowOf(hook func(n int)) *flow {
	hooks := unobserved()
	hooks.WritesPackets = true
	hooks.PacketWrite = func(_ context.Context, _ internal.SessionInfo, p internal.PacketInfo) { hook(p.Bytes) }
	s := &Session{hooks: hooks}
	return s.observed(true)
}

// put adds packets of type pt, each with its number as its size.
func (f *flow) put(pt packet.Type, numbers ...int) {
	for _, i := range numbers {
		f.add("websocket", frame.String, pt, make([]byte, i), false)
	}
}

// waiters returns once n goroutines wait for their turn.
func (f *flow) waiters(t *testing.T, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.turns) == n
	}, 5*time.Second, time.Millisecond)
}

// TestFlowTurns: while a hook is slow, each goroutine with a MESSAGE waits until the hook has had
// that MESSAGE, and calls the hook for none behind it: it hands over to the next goroutine.
func TestFlowTurns(t *testing.T) {
	const writers = 16
	entered, release := make(chan struct{}), make(chan struct{})
	var log callLog
	f := flowOf(func(n int) {
		if n == 1 {
			close(entered)
			<-release
		}
		log.add(n)
	})
	var wg sync.WaitGroup
	for i := 1; i <= writers; i++ {
		f.put(packet.MESSAGE, i)
		wg.Go(func() {
			f.deliver(true)
			assert.Contains(t, log.sizes(), i, "deliver returns before the hook has had the message")
		})
		if i == 1 {
			<-entered
		}
		f.waiters(t, i-1)
	}
	require.Empty(t, log.sizes())
	close(release)
	wg.Wait()
	slices.Sort(log.goid)
	require.Len(t, slices.Compact(log.goid), writers, "a goroutine delivers the message of another one")
	for i, n := range log.got {
		require.Equal(t, i+1, n)
	}
}

// TestFlowControl: a goroutine with a control packet, such as that of the heartbeat or of an
// upgrade, calls the hook for no MESSAGE and waits for no other goroutine. A control packet that it
// leaves is delivered by the goroutine of the MESSAGE before it.
func TestFlowControl(t *testing.T) {
	var log callLog
	entered, release := make(chan struct{}), make(chan struct{})
	f := flowOf(func(n int) {
		log.add(n)
		if n == 5 {
			close(entered)
			<-release
		}
	})
	f.put(packet.PING, 1)
	f.put(packet.MESSAGE, 2)
	f.put(packet.PING, 3)
	f.deliver(false)
	require.Equal(t, []int{1}, log.sizes())
	f.deliver(true) // the goroutine of 2
	require.Equal(t, []int{1, 2, 3}, log.sizes())

	f.put(packet.MESSAGE, 4, 5)
	done := make(chan struct{})
	go func() { defer close(done); f.deliver(true) }()
	<-entered
	f.put(packet.PONG, 6)
	returns(t, "deliver of a control packet", func() { f.deliver(false) })
	close(release)
	<-done
	require.Equal(t, []int{1, 2, 3, 4, 5, 6}, log.sizes())
	require.Zero(t, f.pending.Load())
}

// TestFlowEnds: the close of the session, which a hook can make, releases the goroutines that wait
// for their turn while the hook still runs, and no goroutine waits after it. The one that delivers
// then delivers all.
func TestFlowEnds(t *testing.T) {
	var log callLog
	var s *Session
	entered, release, released := make(chan struct{}), make(chan struct{}), make(chan struct{})
	hooks := unobserved()
	hooks.WritesPackets = true
	hooks.PacketWrite = func(_ context.Context, _ internal.SessionInfo, p internal.PacketInfo) {
		if p.Type != packet.MESSAGE {
			return
		}
		if log.add(p.Bytes); p.Bytes == 1 {
			close(entered)
			<-release
			assert.NoError(t, s.Close())
			returns(t, "a deliver that waited", func() { <-released })
			returns(t, "a later deliver", func() { s.out.Load().deliver(true) })
		}
	}
	s = openObserved(t, newPeerConn(), "websocket", time.Hour, time.Hour, hooks)
	f := s.out.Load()
	f.put(packet.MESSAGE, 1)
	var wg sync.WaitGroup
	wg.Go(func() { f.deliver(true) })
	<-entered
	f.put(packet.MESSAGE, 2, 3)
	go func() { f.deliver(true); close(released) }()
	f.waiters(t, 1)
	close(release)
	returns(t, "deliver", wg.Wait)
	require.Equal(t, []int{1, 2, 3}, log.sizes())
}

// TestFlowPanic: after a panic of the hook the next goroutine that waits goes on.
func TestFlowPanic(t *testing.T) {
	var log callLog
	entered, release := make(chan struct{}), make(chan struct{})
	f := flowOf(func(n int) {
		if n == 1 {
			close(entered)
			<-release
			panic("hook")
		}
		log.add(n)
	})
	f.put(packet.MESSAGE, 1)
	var wg sync.WaitGroup
	wg.Go(func() { assert.PanicsWithValue(t, "hook", func() { f.deliver(true) }) })
	<-entered
	f.put(packet.MESSAGE, 2)
	wg.Go(func() { f.deliver(true) })
	f.waiters(t, 1)
	close(release)
	returns(t, "deliver", wg.Wait)
	require.Equal(t, []int{2}, log.sizes())
}

// TestFlowKeepsNothing: the queue keeps no payload that has been delivered, nor the memory of a
// batch, and nothing at all while nobody observes the packets.
func TestFlowKeepsNothing(t *testing.T) {
	f := flowOf(func(int) {})
	f.redacts = true
	f.s.hooks.Redact = func(string, bool, internal.PacketInfo, []byte) []byte { return nil }
	f.put(packet.MESSAGE, 1, 2, 3, 4, 5)
	put := f.waiting
	f.deliver(true)
	require.Nil(t, f.waiting)
	for _, p := range append(put, f.alone[0]) {
		require.Nil(t, p.payload)
	}

	conn := newPeerConn()
	level := new(slog.LevelVar)
	hooks := unobserved()
	hooks.Log = slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: level}))
	var written atomic.Int32
	hooks.PacketWrite = func(context.Context, internal.SessionInfo, internal.PacketInfo) { written.Add(1) }
	s := openObserved(t, conn, "websocket", time.Hour, time.Hour, hooks)
	readUntilError(s)
	exchange := func() {
		conn.send(t, packet.MESSAGE)
		w, err := s.NextWriter(frame.String)
		require.NoError(t, err)
		(&sink{s, "websocket"}).Wrote(frame.String, packet.MESSAGE, nil, false) // of a connection of this module
		require.NoError(t, w.Close())
		conn.send(t, packet.NOOP) // the reader has finished the message
	}
	exchange()
	require.Nil(t, s.in.Load())
	require.Nil(t, s.out.Load())
	require.Zero(t, written.Load())
	level.Set(logger.LevelTrace) // at runtime
	exchange()
	require.Equal(t, int32(2), written.Load())
	level.Set(slog.LevelInfo)
	exchange()
	require.Equal(t, int32(2), written.Load())
	require.Zero(t, s.in.Load().pending.Load()+s.out.Load().pending.Load())
}

// TestObservedReaderFails: the reader of a packet of an application's transport, which the session
// has read for the hook, ends with the error of the transport.
func TestObservedReaderFails(t *testing.T) {
	hooks := unobserved()
	hooks.ReadsPackets = true
	hooks.PacketRead = func(_ context.Context, _ internal.SessionInfo, p internal.PacketInfo) { assert.Equal(t, 3, p.Bytes) }
	s := &Session{hooks: hooks}
	r := s.received("app", frame.String, packet.MESSAGE, io.NopCloser(io.MultiReader(strings.NewReader("abc"), iotest.ErrReader(errWriteFailed))))
	got, err := io.ReadAll(r)
	require.Equal(t, "abc", string(got))
	require.ErrorIs(t, err, errWriteFailed)
}

// TestObservedWriterClosedTwice: a second Close of the writer of an application's transport is no
// second packet.
func TestObservedWriterClosedTwice(t *testing.T) {
	f := flowOf(func(int) {})
	w := &packetCopy{WriteCloser: struct {
		io.Writer
		io.Closer
	}{io.Discard, io.NopCloser(nil)}, f: f}
	require.NoError(t, w.Close())
	require.NoError(t, w.Close())
	require.Equal(t, int32(1), f.pending.Load())
}

// TestFlowCopiesBorrowed: the redactor gets a borrowed payload as it was when it was written,
// also when the owner has changed it since.
func TestFlowCopiesBorrowed(t *testing.T) {
	f := flowOf(func(int) {})
	f.redacts = true
	var got string
	f.s.hooks.Redact = func(_ string, _ bool, _ internal.PacketInfo, payload []byte) []byte {
		got = string(payload)
		return nil
	}
	data := []byte("before")
	f.add("polling", frame.String, packet.MESSAGE, data, true)
	copy(data, "after!")
	f.deliver(true)
	require.Equal(t, "before", got)
}

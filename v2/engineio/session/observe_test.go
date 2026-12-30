package session

import (
	"context"
	"log/slog"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

// noHooks returns the hooks of a server without an observer.
func noHooks() *internal.SessionHooks {
	return &internal.SessionHooks{
		InitFailed:   func(internal.Handshake, internal.SessionInfo, string, error) {},
		HandshakeEnd: func(internal.Handshake, internal.SessionInfo, string, error) {},
		SessionOpen:  func(ctx context.Context, _ internal.SessionInfo) context.Context { return ctx },
		SessionClose: func(context.Context, internal.SessionInfo, string, error, time.Duration) {},
		UpgradeStart: func(ctx context.Context, _ internal.SessionInfo, _, _ string) context.Context { return ctx },
		UpgradeEnd:   func(context.Context, internal.SessionInfo, string, string, error) {},
		PacketRead:   func(context.Context, internal.SessionInfo, internal.PacketInfo) {},
		PacketWrite:  func(context.Context, internal.SessionInfo, internal.PacketInfo) {},
		PingSent:     func(context.Context, internal.SessionInfo) {},
		PongReceived: func(context.Context, internal.SessionInfo, time.Duration) {},
		Log:          slog.New(slog.DiscardHandler),
	}
}

// openObserved opens a session over conn with hooks, as a server does.
func openObserved(t *testing.T, conn transport.Conn, name string, interval, timeout time.Duration, hooks *internal.SessionHooks) *Session {
	t.Helper()
	s, err := New(conn, "sid1", name, transport.ConnParameters{PingInterval: interval, PingTimeout: timeout}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	r := httptest.NewRequest("GET", "/", nil)
	internal.Observe(s, hooks, internal.Handshake{Ctx: r.Context(), Request: r, Start: time.Now()})
	require.NoError(t, s.InitSession())
	return s
}

// TestSessionOnePingAtATime: while the PING of the session is held by a hook, the timer starts no
// other one; the PING that is due then follows as soon as the hook returns.
func TestSessionOnePingAtATime(t *testing.T) {
	var running, most, calls atomic.Int32
	release := make(chan struct{})
	hooks := noHooks()
	hooks.PingSent = func(context.Context, internal.SessionInfo) {
		most.Store(max(most.Load(), running.Add(1)))
		if calls.Add(1) == 1 {
			<-release
		}
		running.Add(-1)
	}
	conn := newPeerConn()
	s := openObserved(t, conn, "websocket", 10*time.Millisecond, time.Minute, hooks)
	readUntilError(s)
	require.Equal(t, packet.OPEN, conn.receive(t).pt)
	require.Equal(t, packet.PING, conn.receive(t).pt)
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
	hooks := noHooks()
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

// TestReaderGoesOn: on a connection that an upgrade can pause, the reader does not wait for a hook
// that does not return, neither for that of a packet nor for that of a PONG: the pause waits for
// the reader, and the hook can wait for the pause.
func TestReaderGoesOn(t *testing.T) {
	for _, name := range []string{"PacketRead", "PongReceived"} {
		t.Run(name, func(t *testing.T) {
			release, entered := make(chan struct{}), make(chan struct{})
			var once sync.Once
			block := func() { once.Do(func() { close(entered); <-release }) }
			hooks := noHooks()
			if name == "PacketRead" {
				hooks.ReadsPackets = true
				hooks.PacketRead = func(context.Context, internal.SessionInfo, internal.PacketInfo) { block() }
			} else {
				hooks.PongReceived = func(context.Context, internal.SessionInfo, time.Duration) { block() }
			}
			conn := newPeerConn()
			s := openObserved(t, pausablePeer{conn}, "polling", time.Hour, time.Hour, hooks)
			readUntilError(s)
			s.ping()
			conn.send(t, packet.PONG)
			<-entered
			conn.send(t, packet.NOOP)
			conn.send(t, packet.NOOP)
			close(release)
		})
	}
}

// flowOf returns the flow of the packets that a session writes, whose hook is hook.
func flowOf(hook func(n int)) *flow {
	hooks := noHooks()
	hooks.WritesPackets = true
	hooks.PacketWrite = func(_ context.Context, _ internal.SessionInfo, p internal.PacketInfo) { hook(p.Bytes) }
	s := &Session{hooks: hooks}
	s.out = flow{s: s, out: true, always: true}
	s.out.on()
	return &s.out
}

// add adds the packets from first to last, each with its number as its size.
func (f *flow) addNumbers(first, last int) {
	for i := first; i <= last; i++ {
		f.add("websocket", frame.String, packet.MESSAGE, make([]byte, i), false)
	}
}

// TestFlowShare: a goroutine that delivers the packets of others stops after its share, and
// another one goes on in order.
func TestFlowShare(t *testing.T) {
	const packets = 3*flowShare + 1
	returned, done := make(chan struct{}), make(chan struct{})
	var got []int
	f := flowOf(func(n int) {
		if n == flowShare+1 {
			<-returned
		}
		if got = append(got, n); n == packets {
			close(done)
		}
	})
	f.addNumbers(1, packets)
	returns(t, "deliver", f.deliver)
	close(returned)
	returns(t, "the rest", func() { <-done })
	for i, n := range got {
		require.Equal(t, i+1, n)
	}
}

// TestFlowRoom: while a hook is slow, a goroutine that adds packets waits once flowRoom of them
// do, until there is room, and no packet is lost. The queue then gives its memory back.
func TestFlowRoom(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var got []int
	f := flowOf(func(n int) {
		if n == 1 {
			close(entered)
			<-release
		}
		got = append(got, n)
	})
	f.addNumbers(1, 1)
	first := make(chan struct{})
	go func() { defer close(first); f.deliver() }()
	<-entered
	f.addNumbers(2, flowRoom+1)
	returns(t, "deliver with room", f.deliver)
	f.addNumbers(flowRoom+2, 4*flowRoom)
	waited := make(chan struct{})
	go func() { defer close(waited); f.deliver() }()
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.room != nil
	}, 5*time.Second, time.Millisecond, "deliver without room does not wait")
	close(release)
	returns(t, "the waiting deliver", func() { <-waited })
	returns(t, "the first deliver", func() { <-first })
	require.Len(t, got, 4*flowRoom)
	for i, n := range got {
		require.Equal(t, i+1, n)
	}
	require.Nil(t, f.waiting)
}

// TestFlowKeepsNoPayload: a delivered payload is not kept by the queue.
func TestFlowKeepsNoPayload(t *testing.T) {
	f := flowOf(func(int) {})
	f.redacts = true
	f.s.hooks.Redact = func(string, bool, internal.PacketInfo, []byte) []byte { return nil }
	for range 3 {
		f.addNumbers(1, 20)
		f.deliver()
		for _, p := range f.waiting[:cap(f.waiting)] {
			require.Nil(t, p.payload)
		}
	}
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
	f.deliver()
	require.Equal(t, "before", got)
}

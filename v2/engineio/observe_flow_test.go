package engineio_test

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// goid returns the number of the goroutine.
func goid() string {
	buf := make([]byte, 64)
	return string(bytes.Fields(buf[:runtime.Stack(buf, false)])[1])
}

// TestSlowHookSlowsWriters: a writer of messages returns when the PacketWrite hook has had them,
// batches included, so what waits behind a slow hook is no more than the writes in progress. A
// reader gets a message when PacketRead has had it. Nobody calls the hook for more messages than
// those of the writes in progress.
func TestSlowHookSlowsWriters(t *testing.T) {
	const writers, batches, size = 4, 10, 50
	var read, written atomic.Int64
	var mu sync.Mutex
	calls := map[string]int{}
	hooks := &engineio.Hooks{
		PacketRead: func(_ context.Context, _ engineio.SessionInfo, p engineio.PacketInfo) {
			if p.Type == packet.MESSAGE {
				read.Add(1)
			}
		},
		PacketWrite: func(_ context.Context, _ engineio.SessionInfo, p engineio.PacketInfo) {
			if p.Type == packet.MESSAGE {
				time.Sleep(20 * time.Microsecond)
				written.Add(1)
				mu.Lock()
				calls[goid()]++
				mu.Unlock()
			}
		},
	}
	f := newGuardFixture(t, &engineio.Options{Hooks: hooks, PayloadPreviewBytes: 16, PayloadRedactor: func(engineio.PacketPayload) []byte { return nil }})
	conn := f.openPolling(t)
	stop := f.poll(t, conn)
	batch := make([]payload.Packet, size)
	for i := range batch {
		batch[i] = payload.Packet{Frame: frame.String, Type: packet.MESSAGE, Data: []byte("message")}
	}
	var returned atomic.Int64
	var wg sync.WaitGroup
	for range writers {
		wg.Go(func() {
			for range batches {
				n, err := conn.(engineio.BatchWriter).WriteBatch(func() []payload.Packet { return batch })
				assert.NoError(t, err)
				all := returned.Add(int64(n))
				assert.GreaterOrEqual(t, written.Load(), all, "messages wait whose writer has returned")
				mu.Lock()
				assert.LessOrEqual(t, calls[goid()], writers*size)
				calls[goid()] = 0
				mu.Unlock()
			}
		})
	}
	for i := range 5 {
		go request(t, http.MethodPost, f.url+"/?EIO=4&transport=polling&sid="+conn.ID(), "4x", nil)
		_, r, err := conn.NextReader()
		require.NoError(t, err)
		require.Equal(t, int64(i+1), read.Load())
		require.NoError(t, r.Close())
	}
	wg.Wait()
	require.Equal(t, int64(writers*batches*size), written.Load())
	require.NoError(t, conn.Close())
	stop()
}

// TestUpgradeBehindSlowHook: while other goroutines write and a packet hook is slow, a client that
// polls no more after the answer to its probe is upgraded: no goroutine of the upgrade waits for
// the hook calls of messages.
func TestUpgradeBehindSlowHook(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{})
	var once sync.Once
	var log hookLog
	log.on = func(c hookCall) {
		if c.name == "PacketWrite" && c.p.Type == packet.MESSAGE {
			once.Do(func() { close(entered) })
			<-release
		}
	}
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks()})
	conn := f.openPolling(t)
	stop := f.poll(t, conn)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { assert.NoError(t, writeText(conn, "a message")) })
	}
	<-entered
	ws, err := f.dial(t, conn.ID(), nil)
	require.NoError(t, err)
	sendProbe(t, ws)
	stop()
	writePacket(t, ws, packet.UPGRADE, "")
	require.Equal(t, "ok", log.wait(t, "UpgradeEnd", 1)[0].result)
	require.Len(t, log.find("PacketWrite"), 2, "OPEN and the message whose hook has not returned")
	close(release)
	wg.Wait()
	log.wait(t, "PacketWrite", 10)
	require.Contains(t, packets(log.find("PacketWrite")), "pong text 5 websocket", "it waited behind the messages")
}

// TestProbeAnswerReported: the answer to the probe has its PacketWrite at once, also when no poll
// comes that would bring another packet.
func TestProbeAnswerReported(t *testing.T) {
	var log hookLog
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks()})
	conn := f.openPolling(t)
	ws, err := f.dial(t, conn.ID(), nil)
	require.NoError(t, err)
	sendProbe(t, ws)
	require.Equal(t, "pong text 5 websocket", packets(log.wait(t, "PacketWrite", 2))[1])
}

// TestSinkBeforeRequest: the request goroutine serves the connection of an upgrade to polling, and
// a client that has gone makes that connection write its last packet at once. The race detector
// finds a sink that is set later.
func TestSinkBeforeRequest(t *testing.T) {
	var log hookLog
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), Transports: []transport.Transport{&websocket.Transport{}, &polling.Transport{}}})
	for range 50 {
		_, err := f.dial(t, "", nil)
		require.NoError(t, err)
		conn := f.accept(t)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		w := httptest.NewRecorder()
		n := len(log.find("PacketWrite"))
		f.srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=polling&sid="+conn.ID(), nil).WithContext(ctx))
		require.Equal(t, "1", w.Body.String())
		require.Equal(t, "close text 0 polling", packets(log.wait(t, "PacketWrite", n+1))[n])
		require.NoError(t, conn.Close())
	}
}

// TestFirstPacketObserved: a packet that a session writes before any other, the CLOSE of one that
// ends before OPEN has a writer, has its PacketWrite.
func TestFirstPacketObserved(t *testing.T) {
	var log hookLog
	log.on = func(c hookCall) {
		if c.name == "RequestRejected" && c.result == "unknown sid" {
			t.Error("the poll came after the close")
		}
	}
	srv := engineio.NewServer(&engineio.Options{Hooks: log.hooks(), Logger: slog.New(slog.DiscardHandler)})
	defer func() { _ = srv.Close() }()
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // the flush of the first poll ends the session
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=polling", nil).WithContext(ctx))
	require.Equal(t, "1", w.Body.String())
	require.Equal(t, []string{"close text 0 polling"}, packets(log.wait(t, "PacketWrite", 1)))
}

// enabledCall is a log handler that calls on in Enabled.
type enabledCall struct {
	*logtest.Recorder
	on func(slog.Level)
}

func (h enabledCall) Enabled(_ context.Context, l slog.Level) bool { h.on(l); return false }
func (h enabledCall) WithAttrs([]slog.Attr) slog.Handler           { return h }

// TestEnabledHoldsNoPoll: the server asks the log handler whether it wants the records of packets
// before it takes a poll, so an Enabled that does not return holds no other writer.
func TestEnabledHoldsNoPoll(t *testing.T) {
	var armed atomic.Bool
	entered, release := make(chan struct{}), make(chan struct{})
	h := enabledCall{logtest.NewRecorder(), func(l slog.Level) {
		if l == logger.LevelTrace && armed.CompareAndSwap(true, false) {
			close(entered)
			<-release
		}
	}}
	f := newGuardFixture(t, &engineio.Options{Logger: slog.New(h)})
	conn := f.openPolling(t)
	armed.Store(true)
	held := make(chan error, 1)
	go func() { held <- writeText(conn, "held") }()
	<-entered
	go func() { _ = writeText(conn, "another") }()
	_, body := request(t, http.MethodGet, f.url+"/?EIO=4&transport=polling&sid="+conn.ID(), "", nil)
	require.Equal(t, "4another", body)
	close(release)
	_, body = request(t, http.MethodGet, f.url+"/?EIO=4&transport=polling&sid="+conn.ID(), "", nil)
	require.Equal(t, "4held", body)
	require.NoError(t, <-held)
}

// TestTraceAtRuntime: a handler whose level becomes TRACE gets the packets from then on.
func TestTraceAtRuntime(t *testing.T) {
	level := new(slog.LevelVar)
	var out lockedBuffer
	f := newGuardFixture(t, &engineio.Options{Logger: slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: level}))})
	ws, err := f.dial(t, "", nil)
	require.NoError(t, err)
	conn := f.accept(t)
	go readMessages(conn, nil)
	require.NoError(t, writeText(conn, "one"))
	require.NotContains(t, out.String(), "engineio: packet")
	level.Set(logger.LevelTrace)
	require.NoError(t, writeText(conn, "three"))
	require.Contains(t, out.String(), "dir=out pkt_type=message frame=text bytes=5")
	require.NoError(t, send(ws, packet.MESSAGE, "seven"))
	require.Eventually(t, func() bool { return strings.Contains(out.String(), "dir=in pkt_type=message frame=text bytes=5") }, 5*time.Second, time.Millisecond)
	require.NotContains(t, out.String(), "bytes=3")
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

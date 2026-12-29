package socketio_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	sio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// poller is a polling client that polls only when it is told to.
type poller struct {
	tb  testing.TB
	url string
}

// openPoller opens a session and joins the namespace "/", whose socket it returns. The CONNECT
// packet was sent then, but can still count towards the budget of the queue for a moment.
func openPoller(tb testing.TB, srv *sio.Server, base string) (*poller, *sio.Socket) {
	tb.Helper()
	n, err := srv.Namespace(context.Background(), "/")
	require.NoError(tb, err)
	sockets := make(chan *sio.Socket, 1)
	require.NoError(tb, n.OnConnect(func(_ context.Context, s *sio.Socket) error { sockets <- s; return nil }))
	p := &poller{tb, base + "?EIO=4&transport=polling"}
	var open struct{ SID string }
	require.NoError(tb, json.Unmarshal([]byte(p.poll()[0][1:]), &open))
	p.url += "&sid=" + open.SID
	resp, err := http.Post(p.url, "text/plain;charset=UTF-8", strings.NewReader("40"))
	require.NoError(tb, err)
	require.NoError(tb, resp.Body.Close())
	require.Equal(tb, http.StatusOK, resp.StatusCode)
	require.Contains(tb, p.poll()[0], `40{"sid":`)
	return p, <-sockets
}

// poll sends one GET and returns the packets of the response.
func (p *poller) poll() []string {
	p.tb.Helper()
	resp, err := http.Get(p.url)
	require.NoError(p.tb, err)
	body, err := io.ReadAll(resp.Body)
	require.NoError(p.tb, err)
	require.NoError(p.tb, resp.Body.Close())
	require.Equal(p.tb, http.StatusOK, resp.StatusCode, string(body))
	return strings.Split(string(body), "\x1e")
}

var file = sio.NewEvent[struct{ Data sio.Binary }]("file")

// TestPollingSendsWholeQueue: what the server emits while no poll waits arrives in the
// response to the next poll, as from the Node server, with the attachment of a binary event
// right after its envelope.
func TestPollingSendsWholeQueue(t *testing.T) {
	const count = 50
	srv, url := startServer(t, sio.Options{})
	p, s := openPoller(t, srv, url)
	var want []string
	for i := range count {
		if i%10 == 5 {
			require.NoError(t, file.Emit(context.Background(), s, struct{ Data sio.Binary }{[]byte("xyz")}))
			want = append(want, `451-["file",{"Data":{"_placeholder":true,"num":0}}]`, "beHl6")
			continue
		}
		require.NoError(t, chat.Emit(context.Background(), s, message{fmt.Sprint(i)}))
		want = append(want, fmt.Sprintf(`42["chat",{"text":"%d"}]`, i))
	}
	require.Equal(t, want, p.poll())
}

// TestPollingQueueBudget: messages count towards the budget of the queue until they are
// written, so those that wait for a poll fill it and the emit over the limit fails.
func TestPollingQueueBudget(t *testing.T) {
	const limit = 5
	srv, url := startServer(t, sio.Options{OutboundQueueGroups: limit})
	_, s := openPoller(t, srv, url)
	for range limit - 1 { // CONNECT may take the last place
		require.NoError(t, chat.Emit(context.Background(), s, message{}))
	}
	time.Sleep(20 * time.Millisecond) // the writer waits for a poll
	require.NoError(t, chat.Emit(context.Background(), s, message{}))
	require.ErrorIs(t, chat.Emit(context.Background(), s, message{}), sio.ErrWriteBufferFull)
}

// TestShutdownWaitsForPoll: Shutdown returns once the queue has gone out with a poll.
func TestShutdownWaitsForPoll(t *testing.T) {
	srv, url := startServer(t, sio.Options{})
	p, s := openPoller(t, srv, url)
	for range 5 {
		require.NoError(t, chat.Emit(context.Background(), s, message{}))
	}
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), waitFor)
		defer cancel()
		done <- srv.Shutdown(ctx)
	}()
	select {
	case err := <-done:
		t.Fatalf("Shutdown returned %v before the queue was sent", err)
	case <-time.After(50 * time.Millisecond):
	}
	require.Len(t, p.poll(), 5)
	require.NoError(t, receive(t, done))
}

// TestUpgradeUnderEmits: the server emits without a break, every third event with an
// attachment, while a client upgrades from polling to websocket. The client receives every
// event once and in order, some of them on each transport.
func TestUpgradeUnderEmits(t *testing.T) {
	srv, base := startServer(t, sio.Options{OutboundQueueGroups: 1 << 16})
	n := namespace(t, srv, "/")
	type numbered struct {
		N    int
		Data sio.Binary `json:",omitempty"`
	}
	event := sio.NewEvent[numbered]("n")
	stop, emitted := make(chan struct{}), make(chan int, 1)
	require.NoError(t, n.OnConnect(func(_ context.Context, s *sio.Socket) error {
		go func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					emitted <- i
					return
				default:
				}
				v := numbered{N: i}
				if i%3 == 2 {
					v.Data = []byte("xyz")
				}
				if err := event.Emit(context.Background(), s, v); err != nil {
					t.Errorf("emit %d: %v", i, err)
				}
				time.Sleep(20 * time.Microsecond)
			}
		}()
		return nil
	}))

	u, err := url.Parse(base + "?EIO=4")
	require.NoError(t, err)
	p, err := polling.Default.Dial(u, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	params, err := p.(client.Opener).Open()
	require.NoError(t, err)

	type received struct {
		n         int
		transport string
	}
	events := make(chan received, 1<<16)
	assembler, err := parser.NewAssembler(parser.Limits{})
	require.NoError(t, err)
	readEvents := func(c transport.Conn, name string) { // until c ends
		for {
			ft, pt, r, err := c.NextReader()
			if err != nil {
				return
			}
			b, err := io.ReadAll(r)
			if cerr := r.Close(); err != nil || cerr != nil {
				return
			}
			if pt != packet.MESSAGE {
				continue
			}
			feed := assembler.Text
			if ft == frame.Binary {
				feed = assembler.Binary
			}
			pkt, complete, err := feed(b)
			if err != nil {
				t.Errorf("on %s: %v", name, err)
				return
			}
			if !complete || pkt.Type == parser.Connect {
				continue
			}
			var args []json.RawMessage
			var v struct{ N int }
			if json.Unmarshal(pkt.Data, &args) != nil || len(args) != 2 || json.Unmarshal(args[1], &v) != nil {
				t.Errorf("on %s: %s", name, pkt.Data)
				return
			}
			events <- received{v.N, name}
		}
	}
	write := func(c transport.Conn, pt packet.Type, data string) {
		w, err := c.NextWriter(frame.String, pt)
		require.NoError(t, err)
		_, err = w.Write([]byte(data))
		require.NoError(t, err)
		require.NoError(t, w.Close())
	}
	polled := make(chan struct{})
	go func() { defer close(polled); readEvents(p, "polling") }()
	write(p, packet.MESSAGE, "0")
	time.Sleep(20 * time.Millisecond)

	u, err = url.Parse(base + "?EIO=4&sid=" + params.SID)
	require.NoError(t, err)
	ws, err := websocket.Default.Dial(u, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ws.Close() })
	write(ws, packet.PING, "probe")
	_, pt, r, err := ws.NextReader()
	require.NoError(t, err)
	require.Equal(t, packet.PONG, pt)
	require.NoError(t, r.Close())
	time.Sleep(20 * time.Millisecond)
	write(ws, packet.UPGRADE, "")
	receive(t, polled) // the first poll after the switch is refused
	go readEvents(ws, "websocket")
	time.Sleep(20 * time.Millisecond)
	close(stop)

	count, on := receive(t, emitted), map[string]int{}
	for i := range count {
		got := receive(t, events)
		require.Equal(t, i, got.n, "on %s", got.transport)
		on[got.transport]++
	}
	t.Log(on)
	require.Len(t, on, 2, "an upgrade in the middle of the emits")
}

// BenchmarkPollingDrain emits count messages of 32 bytes while a polling client does not poll,
// then polls until it has them all. It logs the polls that one round takes.
func BenchmarkPollingDrain(b *testing.B) {
	for _, count := range []int{1, 50} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			srv, err := sio.NewServer(sio.Options{Logger: slog.New(slog.DiscardHandler), OutboundQueueGroups: 1 << 10})
			require.NoError(b, err)
			ts := httptest.NewServer(srv)
			defer ts.Close()
			defer func() { _ = srv.Close() }()
			p, s := openPoller(b, srv, ts.URL+"/socket.io/")
			text := message{strings.Repeat("m", 32)}
			polls := 0
			b.ReportAllocs()
			for b.Loop() {
				for range count {
					if err := chat.Emit(context.Background(), s, text); err != nil {
						b.Fatal(err)
					}
				}
				for got := 0; got < count; polls++ {
					got += len(p.poll())
				}
			}
			b.Logf("%.1f polls per round", float64(polls)/float64(b.N))
		})
	}
}

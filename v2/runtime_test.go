package socketio_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	sio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

const waitFor = 5 * time.Second

func startServer(t *testing.T, opts sio.Options) (*sio.Server, string) {
	t.Helper()
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	srv, err := sio.NewServer(opts)
	require.NoError(t, err)
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		require.NoError(t, srv.Close())
		ctx, cancel := context.WithTimeout(context.Background(), waitFor)
		defer cancel()
		require.NoError(t, srv.Shutdown(ctx), "goroutines of the server remain")
		ts.CloseClientConnections()
		ts.Close()
	})
	return srv, ts.URL + "/socket.io/"
}

func namespace(t *testing.T, srv *sio.Server, name string) *sio.Namespace {
	t.Helper()
	n, err := srv.Namespace(context.Background(), name)
	require.NoError(t, err)
	return n
}

// peer is a client that speaks packets, so a test sees exactly what is on the wire.
type peer struct {
	t       *testing.T
	conn    engineio.Conn
	packets chan parser.Packet // closed when the connection ends
	wmu     sync.Mutex
}

func dial(t *testing.T, url string, tr transport.Transport) *peer {
	t.Helper()
	if tr == nil {
		tr = &websocket.Transport{}
	}
	d := client.Dialer{Transports: []transport.Transport{tr}}
	conn, err := d.Dial(url, http.Header{"X-Test": {"yes"}})
	require.NoError(t, err)
	p := &peer{t: t, conn: conn, packets: make(chan parser.Packet, 256)}
	t.Cleanup(func() { _ = conn.Close() })
	go p.read()
	return p
}

func (p *peer) read() {
	defer close(p.packets)
	asm, _ := parser.NewAssembler(parser.Limits{})
	for {
		ft, r, err := p.conn.NextReader()
		if err != nil {
			return
		}
		b, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil {
			return
		}
		feed := asm.Text
		if ft == frame.Binary {
			feed = asm.Binary
		}
		if pkt, ok, err := feed(b); err == nil && ok {
			p.packets <- pkt
		}
	}
}

func (p *peer) frame(ft frame.Type, b []byte) {
	p.t.Helper()
	p.wmu.Lock()
	defer p.wmu.Unlock()
	w, err := p.conn.NextWriter(ft)
	require.NoError(p.t, err)
	_, err = w.Write(b)
	require.NoError(p.t, err)
	require.NoError(p.t, w.Close())
}

func (p *peer) send(text string, attachments ...string) {
	p.t.Helper()
	p.frame(frame.String, []byte(text))
	for _, a := range attachments {
		p.frame(frame.Binary, []byte(a))
	}
}

// next returns the next packet as its wire text, with attachments appended as "+bytes".
func (p *peer) next() string {
	p.t.Helper()
	select {
	case pkt, ok := <-p.packets:
		if !ok {
			return "closed"
		}
		text, bin, err := parser.Encode(pkt, parser.Limits{})
		require.NoError(p.t, err)
		for _, b := range bin {
			text = append(append(text, '+'), b...)
		}
		return string(text)
	case <-time.After(waitFor):
		p.t.Fatal("no packet from the server")
		return ""
	}
}

// connect joins nsp and returns the socket ID.
func (p *peer) connect(nsp string) sio.SocketID {
	p.t.Helper()
	p.send("0" + nsp)
	text := p.next()
	require.True(p.t, strings.HasPrefix(text, "0"+nsp+"{"), text)
	var body struct{ SID string }
	require.NoError(p.t, json.Unmarshal([]byte(text[strings.Index(text, "{"):]), &body))
	return sio.SocketID(body.SID)
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(waitFor):
		t.Fatal("timed out")
		panic("unreachable")
	}
}

type message struct {
	Text string `json:"text"`
}

var (
	chat = sio.NewEvent[message]("chat")
	add  = sio.NewAckEvent[sio.Args2[int, int], int]("add")
	ask  = sio.NewAckEvent[string, string]("ask")
)

func TestConnect(t *testing.T) {
	// A polling client that closes between two polls leaves no trace on the server until the
	// heartbeat ends the session, so the heartbeat has to be shorter than waitFor.
	srv, url := startServer(t, sio.Options{
		ConnectTimeout: 300 * time.Millisecond,
		Engine:         engineio.Options{PingInterval: 500 * time.Millisecond, PingTimeout: time.Second},
	})
	type credentials struct{ Token string }
	n := namespace(t, srv, "/auth")
	require.NoError(t, n.Use(sio.Auth(func(_ context.Context, s *sio.Socket, c credentials) error {
		if c.Token != "ok" {
			return errors.New("bad token")
		}
		return s.Join("early")
	})))
	require.NoError(t, n.OnConnect(func(ctx context.Context, s *sio.Socket) error {
		return chat.Emit(ctx, s, message{"hello"})
	}))
	require.Error(t, n.OnConnect(func(context.Context, *sio.Socket) error { return nil }), "second OnConnect")
	slow := namespace(t, srv, "/slow")
	require.NoError(t, slow.Use(func(ctx context.Context, _ *sio.Socket, _ json.RawMessage) error {
		<-ctx.Done()
		time.Sleep(50 * time.Millisecond)
		return nil
	}))

	for _, tr := range []transport.Transport{&websocket.Transport{}, &polling.Transport{}} {
		t.Run(tr.Name(), func(t *testing.T) {
			p := dial(t, url, tr)
			p.send("0/missing,")
			require.Equal(t, `4/missing,{"message":"Invalid namespace"}`, p.next())
			p.send(`0/auth,{"token":"no"}`)
			require.Equal(t, `4/auth,{"message":"bad token"}`, p.next())
			p.send(`0/auth,[1]`)
			require.Equal(t, "closed", p.next(), "a CONNECT payload that is no object is a parse error")

			p = dial(t, url, tr)
			p.send(`0/auth,{"token":"ok"}`)
			require.Contains(t, p.next(), `0/auth,{"sid":"`)
			require.Equal(t, `2/auth,["chat",{"text":"hello"}]`, p.next(), "an emit of OnConnect follows CONNECT")
			res, err := chat.EmitTo(context.Background(), n.To("early"), message{"room"})
			require.NoError(t, err)
			require.Equal(t, 1, res.LocalRecipients, "a room joined in a middleware")
			require.Equal(t, `2/auth,["chat",{"text":"room"}]`, p.next())
			p.send(`0/auth,{"token":"ok"}`)
			require.Contains(t, p.next(), "already connected")
			p.send(`0/slow,`)
			require.Equal(t, `4/slow,{"message":"context deadline exceeded"}`, p.next())
			require.NoError(t, p.conn.Close())
			require.Eventually(t, func() bool {
				res, err := chat.EmitTo(context.Background(), n.To("early"), message{})
				return err == nil && res.LocalRecipients == 0
			}, waitFor, 5*time.Millisecond, "the closed socket stayed in its room")
		})
	}
}

func TestEventsAndAcks(t *testing.T) {
	srv, url := startServer(t, sio.Options{})
	n := namespace(t, srv, "/")
	got := make(chan string, 8)
	require.NoError(t, chat.Handle(n, func(_ context.Context, _ *sio.Socket, m message) error {
		got <- m.Text
		if m.Text == "fail" {
			return errors.New("private detail")
		}
		return nil
	}))
	require.Error(t, chat.Handle(n, func(context.Context, *sio.Socket, message) error { return nil }), "duplicate")
	require.NoError(t, add.Handle(n, func(_ context.Context, _ *sio.Socket, v sio.Args2[int, int]) (int, error) {
		return v.First + v.Second, nil
	}))
	upload := sio.NewAckEvent[struct{ Data sio.Binary }, sio.Binary]("upload")
	require.NoError(t, upload.Handle(n, func(_ context.Context, _ *sio.Socket, v struct{ Data sio.Binary }) (sio.Binary, error) {
		return append(sio.Binary("re:"), v.Data...), nil
	}))
	ping := sio.NewAckEvent[struct{}, struct{}]("nothing")
	require.NoError(t, ping.Handle(n, func(context.Context, *sio.Socket, struct{}) (struct{}, error) { return struct{}{}, nil }))

	p := dial(t, url, nil)
	p.connect("")
	p.send(`2["chat",{"text":"a"}]`)
	p.send(`21["chat",{"text":"b"}]`)
	require.Equal(t, `31[null]`, p.next())
	require.Equal(t, []string{"a", "b"}, []string{receive(t, got), receive(t, got)})
	for in, want := range map[string]string{
		`22["chat",{"text":"fail"}]`: `32[{"code":"internal_error","message":"internal error"}]`,
		`23["chat",7]`:               `33[{"code":"invalid_payload","message":"invalid payload"}]`,
		`24["who"]`:                  `34[{"code":"unknown_event","message":"unknown event"}]`,
		`25["add",2,3]`:              `35[null,5]`,
		`26["add",2]`:                `36[{"code":"invalid_payload","message":"invalid payload"}]`,
		`27["nothing","extra"]`:      `37[null]`,
	} {
		p.send(in)
		require.Equal(t, want, p.next(), in)
	}
	p.send(`51-8["upload",{"Data":{"_placeholder":true,"num":0}}]`, "xyz")
	require.Equal(t, `61-8[null,{"_placeholder":true,"num":0}]+re:xyz`, p.next())

	require.NoError(t, n.OnRaw(func(ctx context.Context, _ *sio.Socket, e sio.RawEvent) error {
		if e.Ack == nil {
			got <- e.Name
			return nil
		}
		return e.Ack.Respond(ctx, e.Args)
	}))
	p.send(`29["who",1,"x"]`)
	require.Equal(t, `39[1,"x"]`, p.next())
	p.send(`2["who"]`)
	for receive(t, got) != "who" { // skips the "fail" handler above
	}
	p.send(`2{"not":"an array"}`)
	require.Equal(t, "closed", p.next())
}

func TestEmitWithAck(t *testing.T) {
	srv, url := startServer(t, sio.Options{AckTimeout: 100 * time.Millisecond, MaxPendingAcks: 1})
	n := namespace(t, srv, "/")
	results := make(chan string, 4)
	require.NoError(t, chat.Handle(n, func(ctx context.Context, s *sio.Socket, m message) error {
		if m.Text == "canceled" {
			c, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
			defer cancel()
			ctx = c
		}
		r, err := ask.EmitWithAck(ctx, s, m.Text)
		results <- fmt.Sprint(r, "|", err)
		return nil
	}))
	p := dial(t, url, nil)
	p.connect("")
	ask := func(text, question string) {
		p.send(`2["chat",{"text":"` + text + `"}]`)
		require.Equal(t, question, p.next())
	}
	ask("one", `20["ask","one"]`)
	p.send(`30[null,"yes"]`)
	require.Equal(t, "yes|<nil>", receive(t, results), "an ack inside a handler")
	ask("two", `21["ask","two"]`)
	p.send(`31[{"code":"nope","message":"no"}]`)
	require.Equal(t, "|socketio: the peer answered nope: no", receive(t, results))
	ask("late", `22["ask","late"]`)
	require.Equal(t, "|"+sio.ErrAckTimeout.Error(), receive(t, results))
	p.send(`32[null,"too late"]`)
	ask("canceled", `23["ask","canceled"]`)
	require.Equal(t, "|"+context.DeadlineExceeded.Error(), receive(t, results))
	ask("gone", `24["ask","gone"]`)
	require.NoError(t, p.conn.Close())
	require.Contains(t, receive(t, results), sio.ErrSocketClosed.Error())
}

func TestRoomsAndBroadcast(t *testing.T) {
	srv, url := startServer(t, sio.Options{})
	n := namespace(t, srv, "/room")
	joined := make(chan *sio.Socket, 1)
	require.NoError(t, chat.Handle(n, func(_ context.Context, s *sio.Socket, m message) error {
		defer func() { joined <- s }()
		return s.Join(sio.Room(m.Text))
	}))
	var peers []*peer
	var sockets []*sio.Socket
	for range 3 {
		p := dial(t, url, nil)
		p.connect("/room,")
		p.send(`2/room,["chat",{"text":"r"}]`)
		peers, sockets = append(peers, p), append(sockets, receive(t, joined))
	}
	require.NoError(t, sockets[2].Leave("r"))
	res, err := chat.EmitTo(context.Background(), n.To("r").Except(sockets[0].ID()), message{"x"})
	require.NoError(t, err)
	require.Equal(t, sio.BroadcastResult{LocalRecipients: 1}, res)
	res, err = chat.EmitTo(context.Background(), n.To(), message{"all"})
	require.NoError(t, err)
	require.Equal(t, 3, res.LocalRecipients)
	require.Equal(t, `2/room,["chat",{"text":"all"}]`, peers[0].next())
	require.Equal(t, `2/room,["chat",{"text":"x"}]`, peers[1].next())
	require.Equal(t, `2/room,["chat",{"text":"all"}]`, peers[1].next())
	require.Equal(t, `2/room,["chat",{"text":"all"}]`, peers[2].next())
	snap, ok := n.LocalSockets().Snapshot(sockets[0].ID())
	require.True(t, ok)
	require.Contains(t, string(snap.Handshake), `"x-test":"yes"`)
}

func TestDisconnect(t *testing.T) {
	srv, url := startServer(t, sio.Options{})
	n := namespace(t, srv, "/")
	reasons := make(chan string, 1)
	var handled atomic.Int32
	require.NoError(t, n.OnDisconnect(func(ctx context.Context, s *sio.Socket, reason string) {
		if ctx.Err() != nil || s.Context().Err() == nil || s.Join("r") == nil {
			reason = "wrong state for " + reason
		}
		reasons <- reason
	}))
	started, release := make(chan struct{}), make(chan struct{})
	require.NoError(t, chat.Handle(n, func(ctx context.Context, s *sio.Socket, m message) error {
		handled.Add(1)
		switch m.Text {
		case "block":
			started <- struct{}{}
			<-ctx.Done()
			<-release
		case "bye":
			_ = chat.Emit(ctx, s, message{"last"})
			return s.Disconnect()
		}
		return nil
	}))

	p := dial(t, url, nil)
	p.connect("")
	p.send(`2["chat",{"text":"bye"}]`)
	require.Equal(t, `2["chat",{"text":"last"}]`, p.next())
	require.Equal(t, `1`, p.next())
	require.Equal(t, "server namespace disconnect", receive(t, reasons))

	p.connect("") // the session stays open for another CONNECT
	p.send(`1`)
	require.Equal(t, "client namespace disconnect", receive(t, reasons))

	p.connect("")
	before := handled.Load()
	p.send(`2["chat",{"text":"block"}]`)
	receive(t, started)
	p.send(`2["chat",{"text":"queued"}]`)
	require.NoError(t, p.conn.Close())
	select {
	case r := <-reasons:
		t.Fatalf("OnDisconnect (%s) ran before the handler returned", r)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	require.Contains(t, []string{"transport close", "transport error"}, receive(t, reasons))
	require.Equal(t, before+1, handled.Load(), "a queued event ran after the end")
}

func TestShutdown(t *testing.T) {
	for _, tr := range []transport.Transport{&websocket.Transport{}, &polling.Transport{}} {
		t.Run(tr.Name(), func(t *testing.T) {
			srv, url := startServer(t, sio.Options{})
			n := namespace(t, srv, "/")
			reasons := make(chan string, 1)
			require.NoError(t, n.OnDisconnect(func(_ context.Context, _ *sio.Socket, r string) { reasons <- r }))
			p := dial(t, url, tr)
			p.connect("")
			for i := range 20 {
				_, err := chat.EmitTo(context.Background(), n.To(), message{fmt.Sprint(i)})
				require.NoError(t, err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), waitFor)
			defer cancel()
			require.NoError(t, srv.Shutdown(ctx))
			require.Equal(t, "server shutting down", receive(t, reasons))
			for i := range 20 {
				require.Equal(t, fmt.Sprintf(`2["chat",{"text":"%d"}]`, i), p.next())
			}
			require.Equal(t, "closed", p.next())
			_, err := srv.Namespace(context.Background(), "/")
			require.ErrorIs(t, err, sio.ErrNamespaceClosed)
			resp, err := http.Get(url + "?EIO=4&transport=polling")
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
		})
	}
	t.Run("deadline", func(t *testing.T) {
		srv, url := startServer(t, sio.Options{})
		n := namespace(t, srv, "/")
		started, release := make(chan struct{}), make(chan struct{})
		require.NoError(t, chat.Handle(n, func(context.Context, *sio.Socket, message) error {
			close(started)
			<-release
			return nil
		}))
		p := dial(t, url, nil)
		p.connect("")
		p.send(`2["chat",{}]`)
		receive(t, started)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, srv.Shutdown(ctx), context.DeadlineExceeded)
		close(release)
	})
}

// TestOutboundOverflow pins the contract of OutboundQueueGroups on a peer that does not
// read: the emit that does not fit fails and the session ends.
func TestOutboundOverflow(t *testing.T) {
	full := make(chan sio.SocketInfo, 1)
	srv, url := startServer(t, sio.Options{
		OutboundQueueGroups: 2,
		Hooks:               &sio.Hooks{WriteBufferFull: func(_ context.Context, s sio.SocketInfo) { full <- s }},
	})
	n := namespace(t, srv, "/")
	sockets := make(chan *sio.Socket, 1)
	require.NoError(t, n.OnConnect(func(_ context.Context, s *sio.Socket) error { sockets <- s; return nil }))
	// A polling client that never polls after the handshake leaves everything queued.
	resp, err := http.Get(url + "?EIO=4&transport=polling")
	require.NoError(t, err)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	var open struct{ SID string }
	require.NoError(t, json.Unmarshal(body[1:], &open))
	resp, err = http.Post(url+"?EIO=4&transport=polling&sid="+open.SID, "text/plain;charset=UTF-8", strings.NewReader("40"))
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.NoError(t, resp.Body.Close())
	s := receive(t, sockets)
	require.Eventually(t, func() bool {
		return errors.Is(chat.Emit(context.Background(), s, message{}), sio.ErrWriteBufferFull)
	}, waitFor, time.Millisecond)
	require.Equal(t, string(s.ID()), receive(t, full).SocketID)
	select {
	case <-s.Context().Done():
	case <-time.After(waitFor):
		t.Fatal("the socket outlived the overflow")
	}
	require.ErrorIs(t, chat.Emit(context.Background(), s, message{}), sio.ErrSocketClosed)
}

func TestHandlerQueueOverflow(t *testing.T) {
	srv, url := startServer(t, sio.Options{HandlerQueueEvents: 1})
	n := namespace(t, srv, "/")
	require.NoError(t, chat.Handle(n, func(ctx context.Context, _ *sio.Socket, _ message) error {
		<-ctx.Done()
		return nil
	}))
	p := dial(t, url, nil)
	p.connect("")
	for range 3 {
		p.send(`2["chat",{}]`)
	}
	require.Equal(t, "1", p.next())
	p.connect("") // the session survives
}

func TestNamespaceCreation(t *testing.T) {
	var calls atomic.Int32
	hold := make(chan struct{})
	srv, _ := startServer(t, sio.Options{Adapter: func(ctx context.Context, n *sio.Namespace) (sio.Adapter, error) {
		if calls.Add(1) == 1 {
			return nil, errors.New("broker down")
		}
		select {
		case <-hold:
		case <-ctx.Done():
		}
		return nil, ctx.Err()
	}})
	_, err := srv.Namespace(context.Background(), "x")
	require.ErrorContains(t, err, `namespace "/x": broker down`)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			_, err := srv.Namespace(ctx, "/x")
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("got %v", err)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 2, calls.Load(), "concurrent calls share one creation")
	result := make(chan error, 1)
	go func() { _, err := srv.Namespace(context.Background(), "/x"); result <- err }()
	time.Sleep(20 * time.Millisecond)
	require.NoError(t, srv.Close())
	require.ErrorIs(t, receive(t, result), sio.ErrNamespaceClosed)
}

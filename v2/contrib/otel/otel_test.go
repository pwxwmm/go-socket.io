package otelsocketio_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	otelsocketio "github.com/sshaplygin/go-socket.io/v2/contrib/otel/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

const traceparent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type link struct {
	t    *testing.T
	conn engineio.Conn
}

func (l link) send(text string) {
	l.t.Helper()
	w, err := l.conn.NextWriter(frame.String)
	check(l.t, err)
	_, err = io.WriteString(w, text)
	check(l.t, err)
	check(l.t, w.Close())
}

func (l link) expect(prefix string) {
	l.t.Helper()
	_, r, err := l.conn.NextReader()
	check(l.t, err)
	b, err := io.ReadAll(r)
	check(l.t, err)
	check(l.t, r.Close())
	if !strings.HasPrefix(string(b), prefix) {
		l.t.Fatalf("got %s, want %s...", b, prefix)
	}
}

// TestSpans runs one session and checks the shape of its traces: which span is the parent
// of which, and that every span outside the handshake trace links back to it.
func TestSpans(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	engineHooks, socketHooks := otelsocketio.NewHooks(
		otelsocketio.WithTracerProvider(provider), otelsocketio.WithPropagators(propagation.TraceContext{}))
	srv, err := socketio.NewServer(socketio.Options{
		Logger: slog.New(slog.DiscardHandler), Hooks: socketHooks, Engine: engineio.Options{Hooks: engineHooks},
	})
	check(t, err)
	n, err := srv.Namespace(context.Background(), "/chat")
	check(t, err)
	message := socketio.NewEvent[string]("message")
	ask := socketio.NewAckEvent[string, string]("ask")
	check(t, message.Handle(n, func(ctx context.Context, s *socketio.Socket, text string) error {
		if text == "fail" {
			return errors.New("boom")
		}
		_, inner := provider.Tracer("app").Start(ctx, "app.work")
		inner.End()
		if _, err := ask.EmitWithAck(ctx, s, "sure?"); err != nil {
			return err
		}
		_, err := message.EmitTo(ctx, n.To(), text)
		return err
	}))
	ts := httptest.NewServer(srv)
	defer ts.Close()

	d := client.Dialer{Transports: []transport.Transport{&websocket.Transport{}}}
	conn, err := d.Dial(ts.URL+"/socket.io/", http.Header{"Traceparent": {traceparent}})
	check(t, err)
	l := link{t, conn}
	l.send("0/missing,")
	l.expect("4/missing,")
	l.send("0/chat,")
	l.expect("0/chat,")
	l.send(`2/chat,["message","hi"]`)
	l.expect(`2/chat,0["ask","sure?"]`)
	l.send(`3/chat,0[null,"yes"]`)
	l.expect(`2/chat,["message","hi"]`)
	l.send(`2/chat,7["message","fail"]`)
	l.expect(`3/chat,7[{"code":"internal_error"`)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	check(t, srv.Shutdown(ctx))

	spans := map[string]sdktrace.ReadOnlySpan{}
	for _, s := range rec.Ended() {
		name := s.Name()
		if _, dup := spans[name]; dup {
			name += "#2"
		}
		spans[name] = s
	}
	if started, ended := len(rec.Started()), len(rec.Ended()); started != ended || ended != 8 {
		t.Errorf("%d spans started, %d ended, want 8", started, ended)
	}
	get := func(name string) sdktrace.ReadOnlySpan {
		t.Helper()
		s := spans[name]
		if s == nil {
			t.Fatalf("no span %q in %d spans", name, len(spans))
		}
		return s
	}
	handshake := get("engineio.handshake")
	if got := handshake.Parent().SpanID().String(); got != "b7ad6b7169203331" {
		t.Errorf("handshake parent %s", got)
	}
	event := get("socketio.event /chat message")
	for _, name := range []string{"socketio.connect /missing", "socketio.connect /chat", "socketio.event /chat message", "socketio.event /chat message#2"} {
		s := get(name)
		if s.Parent().IsValid() || s.SpanContext().TraceID() == handshake.SpanContext().TraceID() {
			t.Errorf("%s is not the root of a trace of its own", name)
		}
		if len(s.Links()) != 1 || s.Links()[0].SpanContext.SpanID() != handshake.SpanContext().SpanID() {
			t.Errorf("%s does not link to the handshake", name)
		}
	}
	for _, name := range []string{"app.work", "socketio.emit /chat ask", "socketio.broadcast /chat message"} {
		if s := get(name); s.Parent().SpanID() != event.SpanContext().SpanID() {
			t.Errorf("%s is not a child of the event", name)
		}
	}
	for name, want := range map[string]codes.Code{
		"engineio.handshake": codes.Unset, "socketio.connect /missing": codes.Error, "socketio.connect /chat": codes.Unset,
		"socketio.event /chat message": codes.Unset, "socketio.event /chat message#2": codes.Error,
	} {
		if got := get(name).Status().Code; got != want {
			t.Errorf("%s: status %v, want %v", name, got, want)
		}
	}
	if event.SpanKind() != trace.SpanKindConsumer {
		t.Errorf("event kind %v", event.SpanKind())
	}
}

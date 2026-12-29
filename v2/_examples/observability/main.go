// Command observability is a chat server on go-socket.io v2 that exports a trace of every
// handshake, connect, event, acknowledged emit and broadcast over OTLP/HTTP.
package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	otelsocketio "github.com/sshaplygin/go-socket.io/v2/contrib/otel/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
)

type credentials struct {
	Name string `json:"name"`
}

type message struct {
	From string `json:"from"`
	Text string `json:"text"`
}

type receipt struct {
	Recipients int `json:"recipients"`
}

var (
	chat    = socketio.NewAckEvent[message, receipt]("message")
	posted  = socketio.NewEvent[message]("message")
	confirm = socketio.NewAckEvent[string, bool]("confirm")
	upload  = socketio.NewAckEvent[socketio.Args2[string, socketio.Binary], int]("upload")
)

const room = socketio.Room("lobby")

func main() {
	if err := run(); err != nil {
		panic(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// The endpoint is OTEL_EXPORTER_OTLP_ENDPOINT, http://localhost:4318 by default.
	exporter, err := otlptracehttp.New(ctx, otlptracehttp.WithInsecure())
	if err != nil {
		return err
	}
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter, sdktrace.WithBatchTimeout(time.Second)),
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", "go-socket.io-chat"))),
	)
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})

	engineHooks, socketHooks := otelsocketio.NewHooks()
	io, err := socketio.NewServer(socketio.Options{
		Hooks:  socketHooks,
		Engine: engineio.Options{Hooks: engineHooks},
	})
	if err != nil {
		return err
	}
	if err := register(ctx, io); err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.Handle("/socket.io/", io)
	addr := os.Getenv("ADDR")
	if addr == "" {
		addr = "127.0.0.1:8080"
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(listener) }()
	println("listening on http://" + listener.Addr().String())

	select {
	case <-ctx.Done():
	case err = <-served:
	}
	end, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Socket.IO first: its sessions hold connections http.Server does not close.
	return errors.Join(err, io.Shutdown(end), srv.Shutdown(end), provider.Shutdown(end))
}

func register(ctx context.Context, io *socketio.Server) error {
	n, err := io.Namespace(ctx, "/chat")
	if err != nil {
		return err
	}
	tracer := otel.Tracer("chat")
	return errors.Join(
		n.Use(socketio.Auth(func(_ context.Context, s *socketio.Socket, c credentials) error {
			if c.Name == "" {
				return errors.New("a name is required")
			}
			return s.Join(room)
		})),
		chat.Handle(n, func(ctx context.Context, s *socketio.Socket, m message) (receipt, error) {
			if strings.TrimSpace(m.Text) == "" {
				return receipt{}, errors.New("empty message")
			}
			_, save := tracer.Start(ctx, "chat.save")
			time.Sleep(3 * time.Millisecond) // a database would be here
			save.End()
			if _, err := confirm.EmitWithAck(ctx, s, m.Text); err != nil {
				return receipt{}, err
			}
			res, err := posted.EmitTo(ctx, n.To(room).Except(s.ID()), m)
			return receipt{Recipients: res.LocalRecipients}, err
		}),
		upload.Handle(n, func(_ context.Context, _ *socketio.Socket, f socketio.Args2[string, socketio.Binary]) (int, error) {
			return len(f.Second), nil
		}),
	)
}

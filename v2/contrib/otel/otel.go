// Package otelsocketio traces a go-socket.io v2 server with OpenTelemetry. NewHooks
// returns the observer hooks to set in engineio.Options.Hooks and socketio.Options.Hooks.
//
// The spans:
//
//	engineio.handshake                 child of the span or traceparent of the request
//	engineio.upgrade                   linked to the handshake
//	socketio.connect {nsp}             linked to the handshake
//	socketio.event {nsp} {event}       linked to the handshake; parent of what the handler does
//	socketio.emit {nsp} {event}        an emit with acknowledgement, child of the caller's span
//	socketio.broadcast {nsp} {event}   child of the caller's span
//
// An event starts a trace of its own, because a session outlives its handshake by hours.
// Metrics are not provided.
package otelsocketio

import (
	"context"
	"net/http"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
)

const scope = "github.com/sshaplygin/go-socket.io/v2/contrib/otel/v2"

type config struct {
	provider    trace.TracerProvider
	propagators propagation.TextMapPropagator
}

// Option configures NewHooks.
type Option func(*config)

// WithTracerProvider selects the provider; the default is otel.GetTracerProvider at the
// time of NewHooks. The application owns the provider and shuts it down.
func WithTracerProvider(p trace.TracerProvider) Option { return func(c *config) { c.provider = p } }

// WithPropagators selects how the parent of a handshake is read from the request headers;
// the default is otel.GetTextMapPropagator at the time of NewHooks.
func WithPropagators(p propagation.TextMapPropagator) Option {
	return func(c *config) { c.propagators = p }
}

type handshakeKey struct{}

// NewHooks returns the hooks of both layers. Set both: the spans of a session link to the
// handshake that the Engine.IO hooks record.
func NewHooks(opts ...Option) (*engineio.Hooks, *socketio.Hooks) {
	c := config{provider: otel.GetTracerProvider(), propagators: otel.GetTextMapPropagator()}
	for _, o := range opts {
		o(&c)
	}
	b := bridge{tracer: c.provider.Tracer(scope), propagators: c.propagators}
	return b.engine(), b.socket()
}

type bridge struct {
	tracer      trace.Tracer
	propagators propagation.TextMapPropagator
}

// root starts a span in a trace of its own, linked to the handshake of the session.
func (b bridge) root(ctx context.Context, name string, kind trace.SpanKind, attrs ...attribute.KeyValue) context.Context {
	opts := []trace.SpanStartOption{trace.WithNewRoot(), trace.WithSpanKind(kind), trace.WithAttributes(attrs...)}
	if sc, ok := ctx.Value(handshakeKey{}).(trace.SpanContext); ok {
		opts = append(opts, trace.WithLinks(trace.Link{SpanContext: sc}))
	}
	ctx, _ = b.tracer.Start(ctx, name, opts...)
	return ctx
}

func (b bridge) child(ctx context.Context, name string, attrs ...attribute.KeyValue) context.Context {
	ctx, _ = b.tracer.Start(ctx, name, trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(attrs...))
	return ctx
}

// end ends the span of ctx, which a start hook of this package returned.
func end(ctx context.Context, err error, attrs ...attribute.KeyValue) {
	span := trace.SpanFromContext(ctx)
	span.SetAttributes(attrs...)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

func (b bridge) engine() *engineio.Hooks {
	return &engineio.Hooks{
		HandshakeStart: func(ctx context.Context, r *http.Request) context.Context {
			if !trace.SpanContextFromContext(ctx).IsValid() {
				ctx = b.propagators.Extract(ctx, propagation.HeaderCarrier(r.Header))
			}
			ctx, _ = b.tracer.Start(ctx, "engineio.handshake", trace.WithSpanKind(trace.SpanKindServer),
				trace.WithAttributes(attribute.String("http.request.method", r.Method)))
			return ctx
		},
		HandshakeEnd: func(ctx context.Context, s engineio.SessionInfo, r engineio.HandshakeResult) {
			end(ctx, r.Err, attribute.String("sid", s.SID), attribute.String("transport", s.Transport),
				attribute.String("remote_addr", s.RemoteAddr), attribute.String("result", r.Result))
		},
		SessionOpen: func(ctx context.Context, _ engineio.SessionInfo) context.Context {
			// The handshake span has ended: keep it for links and leave no active span.
			ctx = context.WithValue(ctx, handshakeKey{}, trace.SpanContextFromContext(ctx))
			return trace.ContextWithSpanContext(ctx, trace.SpanContext{})
		},
		UpgradeStart: func(ctx context.Context, s engineio.SessionInfo, from, to string) context.Context {
			return b.root(ctx, "engineio.upgrade", trace.SpanKindInternal,
				attribute.String("sid", s.SID), attribute.String("from", from), attribute.String("to", to))
		},
		UpgradeEnd: func(ctx context.Context, _ engineio.SessionInfo, _, _ string, err error) { end(ctx, err) },
	}
}

func socketAttributes(s socketio.SocketInfo, more ...attribute.KeyValue) []attribute.KeyValue {
	return append([]attribute.KeyValue{
		attribute.String("sid", s.SID), attribute.String("socket_id", s.SocketID), attribute.String("nsp", s.Namespace),
	}, more...)
}

func (b bridge) socket() *socketio.Hooks {
	return &socketio.Hooks{
		ConnectStart: func(ctx context.Context, s socketio.SocketInfo) context.Context {
			return b.root(ctx, "socketio.connect "+s.Namespace, trace.SpanKindServer, socketAttributes(s)...)
		},
		ConnectEnd: func(ctx context.Context, _ socketio.SocketInfo, err error, _ time.Duration) { end(ctx, err) },
		EventStart: func(ctx context.Context, e socketio.EventInfo) context.Context {
			attrs := socketAttributes(e.Socket, attribute.String("event", e.Event), attribute.Bool("handler_found", e.HandlerFound))
			if e.NeedAck {
				attrs = append(attrs, attribute.Int64("ack_id", int64(e.AckID)))
			}
			return b.root(ctx, "socketio.event "+e.Socket.Namespace+" "+e.Event, trace.SpanKindConsumer, attrs...)
		},
		EventEnd: func(ctx context.Context, _ socketio.EventInfo, r socketio.EventResult) {
			end(ctx, r.Err, attribute.String("result", r.Result), attribute.Bool("ack_queued", r.AckQueued))
		},
		EmitStart: func(ctx context.Context, e socketio.EmitInfo) context.Context {
			return b.child(ctx, "socketio.emit "+e.Socket.Namespace+" "+e.Event,
				socketAttributes(e.Socket, attribute.String("event", e.Event), attribute.Int64("ack_id", int64(e.AckID)))...)
		},
		EmitEnd: func(ctx context.Context, _ socketio.EmitInfo, err error, _ time.Duration) { end(ctx, err) },
		BroadcastStart: func(ctx context.Context, i socketio.BroadcastInfo) context.Context {
			return b.child(ctx, "socketio.broadcast "+i.Namespace+" "+i.Event,
				attribute.String("nsp", i.Namespace), attribute.String("event", i.Event),
				attribute.Int("rooms.count", len(i.Rooms)), attribute.Int("except.count", len(i.Except)),
				attribute.Bool("local", i.Local))
		},
		BroadcastEnd: func(ctx context.Context, _ socketio.BroadcastInfo, r socketio.BroadcastResult, err error) {
			end(ctx, err, attribute.Int("recipients", r.LocalRecipients), attribute.Bool("published", r.Published))
		},
	}
}

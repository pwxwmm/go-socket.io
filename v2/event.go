package socketio

import (
	"context"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// Args2 is an event payload that expands to exactly two positional arguments. An
// ordinary T, including a struct or slice, is one positional JSON argument.
type Args2[A, B any] struct {
	First  A
	Second B
}

// Binary marks bytes that travel as a binary attachment, including when nested in
// a struct, slice or map payload.
type Binary []byte

// SocketIOBinary implements parser.BinaryValue.
func (b Binary) SocketIOBinary() []byte { return []byte(b) }

var _ parser.BinaryValue = Binary(nil)

// Event describes an event whose payload type is T. The descriptor, not an untyped
// namespace method, keeps the payload and handler types related.
type Event[T any] struct {
	name string
}

// NewEvent returns the descriptor of the event called name.
func NewEvent[T any](name string) Event[T] { return Event[T]{name: name} }

// Name returns the event name.
func (e Event[T]) Name() string { return e.name }

// Handle registers h on nsp. A second handler for the same event name returns an error.
// The events of one socket are handled one after another in the order received; ctx is
// done when the socket ends. An error of h is logged, and a client that asked for an
// acknowledgement gets a generic error envelope. A panic of h is not recovered.
func (e Event[T]) Handle(nsp *Namespace, h func(context.Context, *Socket, T) error) error {
	if h == nil {
		return errNilHandler
	}
	return nsp.handle(e.name, func(ctx context.Context, s *Socket, args parser.Arguments) (parser.Arguments, error) {
		v, err := decodeArguments[T](args, s.parserLimits())
		if err != nil {
			return parser.Arguments{}, decodeError{err}
		}
		return parser.Arguments{}, h(ctx, s, v)
	})
}

// HandleClient registers h on a client in place of a server namespace. There is no v2
// client yet (roadmap 2.3C): it returns ErrNotImplemented.
func (e Event[T]) HandleClient(c ClientRegistration, h func(context.Context, Endpoint, T) error) error {
	return ErrNotImplemented
}

// Emit sends v to one endpoint. v is encoded before Emit returns. A nil error means the
// event was queued, not that the peer received it.
func (e Event[T]) Emit(ctx context.Context, to Endpoint, v T) error {
	p, err := eventPacket(e.name, v, endpointLimits(to))
	if err != nil {
		return err
	}
	return to.SendPacket(ctx, p)
}

// EmitTo broadcasts v to the selection b. The result counts local enqueues and
// broker acceptance, never remote delivery; it is partial when an error is returned.
func (e Event[T]) EmitTo(ctx context.Context, b BroadcastOperator, v T) (BroadcastResult, error) {
	if b.nsp == nil || b.nsp.srv == nil {
		return BroadcastResult{}, ErrNamespaceClosed
	}
	p, err := eventPacket(e.name, v, b.nsp.srv.limits)
	if err != nil {
		return BroadcastResult{}, err
	}
	return b.broadcast(ctx, e.name, p)
}

// AckEvent describes an event with payload type T that is answered with a value of
// type R. The runtime acknowledges with the error-first convention: success is
// [null, ...resultArgs] and failure is [{"code": "...", "message": "..."}].
type AckEvent[T, R any] struct {
	name string
}

// NewAckEvent returns the descriptor of the acknowledged event called name.
func NewAckEvent[T, R any](name string) AckEvent[T, R] { return AckEvent[T, R]{name: name} }

// Name returns the event name.
func (e AckEvent[T, R]) Name() string { return e.name }

// Handle registers h on nsp as Event.Handle does. The result of h is sent when the
// client asked for an acknowledgement and dropped otherwise.
func (e AckEvent[T, R]) Handle(nsp *Namespace, h func(context.Context, *Socket, T) (R, error)) error {
	if h == nil {
		return errNilHandler
	}
	return nsp.handle(e.name, func(ctx context.Context, s *Socket, args parser.Arguments) (parser.Arguments, error) {
		v, err := decodeArguments[T](args, s.parserLimits())
		if err != nil {
			return parser.Arguments{}, decodeError{err}
		}
		r, err := h(ctx, s, v)
		if err != nil {
			return parser.Arguments{}, err
		}
		return encodeArguments(r, s.parserLimits())
	})
}

// HandleClient registers h on a client in place of a server namespace. There is no v2
// client yet (roadmap 2.3C): it returns ErrNotImplemented.
func (e AckEvent[T, R]) HandleClient(c ClientRegistration, h func(context.Context, Endpoint, T) (R, error)) error {
	return ErrNotImplemented
}

// EmitWithAck sends v and waits for the peer's answer, which must follow the error-first
// convention. An error envelope of the peer is returned as an error with its code and
// message. A server socket ends the wait as Socket.RequestAck documents.
func (e AckEvent[T, R]) EmitWithAck(ctx context.Context, to Endpoint, v T) (R, error) {
	var zero R
	l := endpointLimits(to)
	p, err := eventPacket(e.name, v, l)
	if err != nil {
		return zero, err
	}
	args, err := to.RequestAck(ctx, p)
	if err != nil {
		return zero, err
	}
	return decodeReply[R](args, l)
}

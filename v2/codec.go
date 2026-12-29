package socketio

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// Args2 implements argumentsEncoder and, on its pointer, argumentsDecoder; every other
// type is one positional JSON argument, and struct{} is none.
type (
	argumentsEncoder interface {
		encodeArguments(parser.Limits) (parser.Arguments, error)
	}
	argumentsDecoder interface {
		decodeArguments(parser.Arguments, parser.Limits) error
	}
)

func encodeArguments[T any](v T, l parser.Limits) (parser.Arguments, error) {
	switch x := any(v).(type) {
	case argumentsEncoder:
		return x.encodeArguments(l)
	case struct{}:
		return parser.Arguments{}, nil
	}
	args, err := parser.JSON[T](l).Encode(v)
	if err != nil {
		return parser.Arguments{}, limitError(err)
	}
	return args, nil
}

func decodeArguments[T any](args parser.Arguments, l parser.Limits) (T, error) {
	var v T
	if d, ok := any(&v).(argumentsDecoder); ok {
		return v, d.decodeArguments(args, l)
	}
	if _, ok := any(v).(struct{}); ok {
		return v, nil
	}
	return parser.JSON[T](l).Decode(args)
}

func (a Args2[A, B]) encodeArguments(l parser.Limits) (parser.Arguments, error) {
	first, err := encodeArguments(a.First, l)
	if err != nil {
		return parser.Arguments{}, err
	}
	second, err := encodeArguments(a.Second, l)
	if err != nil {
		return parser.Arguments{}, err
	}
	return parser.Concat(first, second)
}

func (a *Args2[A, B]) decodeArguments(args parser.Arguments, l parser.Limits) error {
	if len(args.Values) != 2 {
		return parser.ErrArity
	}
	first, err := args.Slice(0, 1)
	if err != nil {
		return err
	}
	second, err := args.Slice(1, 2)
	if err != nil {
		return err
	}
	if a.First, err = decodeArguments[A](first, l); err != nil {
		return err
	}
	a.Second, err = decodeArguments[B](second, l)
	return err
}

// endpointLimits returns the limits of a server socket and the defaults for another
// endpoint.
func endpointLimits(to Endpoint) parser.Limits {
	if s, ok := to.(interface{ parserLimits() parser.Limits }); ok {
		return s.parserLimits()
	}
	return parser.Limits{}
}

// eventPacket encodes v as the event called name. The endpoint sets the namespace.
func eventPacket[T any](name string, v T, l parser.Limits) (parser.Packet, error) {
	args, err := encodeArguments(v, l)
	if err != nil {
		return parser.Packet{}, err
	}
	return parser.EventPacket("", nil, name, args)
}

// decodeReply reads an error-first acknowledgement: [null, ...results] or [envelope].
func decodeReply[R any](args parser.Arguments, l parser.Limits) (R, error) {
	var zero R
	if len(args.Values) == 0 {
		return zero, errors.New("socketio: the acknowledgement is not error-first: it has no arguments")
	}
	if string(args.Values[0]) == "null" {
		results, err := args.Slice(1, len(args.Values))
		if err != nil {
			return zero, err
		}
		r, err := decodeArguments[R](results, l)
		if err != nil {
			return zero, fmt.Errorf("socketio: invalid acknowledgement: %w", err)
		}
		return r, nil
	}
	var e ackEnvelope
	if json.Unmarshal(args.Values[0], &e) != nil || e.Code == "" {
		return zero, errors.New("socketio: the acknowledgement is not error-first")
	}
	return zero, fmt.Errorf("socketio: the peer answered %s: %s", e.Code, e.Message)
}

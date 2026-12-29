package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// job is an event waiting for the worker of its socket.
type job struct {
	ctx   context.Context // of EventStart
	info  EventInfo
	args  parser.Arguments
	size  int
	start time.Time
}

// handler runs a typed handler. The result is the acknowledgement of a success, without
// the leading null. A payload that does not decode is a decodeError.
type handler func(ctx context.Context, s *Socket, args parser.Arguments) (parser.Arguments, error)

type decodeError struct{ err error }

func (e decodeError) Error() string { return "socketio: invalid payload: " + e.err.Error() }
func (e decodeError) Unwrap() error { return e.err }

// The codes of the error envelope of an acknowledgement.
const (
	codeInternal       = "internal_error"
	codeInvalidPayload = "invalid_payload"
	codeUnknownEvent   = "unknown_event"
)

var (
	errNoHandler        = errors.New("socketio: no handler for the event")
	errHandlerQueueFull = errors.New("socketio: handler queue full")
)

// receive queues an event for the worker. It runs on the reader and does not block: a
// full queue ends the socket. An error means the peer broke the protocol.
func (s *Socket) receive(p parser.Packet) error {
	name, args, err := parser.EventArguments(p)
	if err != nil {
		return err
	}
	j := job{args: args, size: len(p.Data), start: time.Now()}
	for _, b := range p.Attachments {
		j.size += len(b)
	}
	h, raw := s.nsp.handler(name)
	j.info = EventInfo{Socket: s.info(), Event: name, NeedAck: p.ID != nil, HandlerFound: h != nil || raw != nil}
	if p.ID != nil {
		j.info.AckID = *p.ID
	}
	j.ctx = s.nsp.srv.hooks.EventStart(s.ctx, j.info)

	s.mu.Lock()
	switch {
	case s.state != stateOpen:
		err = ErrSocketClosed
	case len(s.jobs) == cap(s.jobs) || j.size > s.nsp.srv.opts.HandlerQueueBytes-s.jobBytes:
		err = errHandlerQueueFull
	default:
		s.jobBytes += j.size
		s.jobs <- j // the reader is the only sender, so there is room
	}
	s.mu.Unlock()
	if err == nil {
		return nil
	}
	s.finishEvent(j, EventResult{Result: EventResultClosed, Err: err})
	if errors.Is(err, errHandlerQueueFull) {
		s.nsp.srv.log.Warn("socketio: unhandled error", "sid", j.info.Socket.SID, "nsp", s.nsp.name, "event", name, "err", err)
		return s.Disconnect()
	}
	return nil
}

func (s *Socket) finishEvent(j job, r EventResult) {
	r.Duration = time.Since(j.start)
	s.nsp.srv.hooks.EventEnd(j.ctx, j.info, r)
}

// work runs the events of the socket one after another in the order received, and then
// its end: queued events are discarded, and OnDisconnect runs.
func (s *Socket) work() {
	defer s.nsp.srv.workers.Done()
	for {
		select {
		case <-s.done:
			s.report()
			return
		default:
		}
		select {
		case <-s.done:
		case j := <-s.jobs:
			s.mu.Lock()
			s.jobBytes -= j.size
			s.mu.Unlock()
			s.finishEvent(j, s.run(j))
		}
	}
}

func (s *Socket) report() {
	for {
		select {
		case j := <-s.jobs:
			s.finishEvent(j, EventResult{Result: EventResultClosed, Err: ErrSocketClosed})
			continue
		default:
		}
		break
	}
	s.mu.Lock()
	reason, lived := s.reason, time.Since(s.opened)
	s.mu.Unlock()
	ctx := context.WithoutCancel(s.ctx)
	s.nsp.srv.hooks.Disconnect(ctx, s.info(), reason, lived)
	if f := s.nsp.disconnected(); f != nil {
		f(ctx, s, reason)
	}
}

// run calls the handler of j and queues its acknowledgement.
func (s *Socket) run(j job) EventResult {
	ctx := handlerContext{s.ctx, j.ctx}
	h, raw := s.nsp.handler(j.info.Event)
	var ack *responder
	if j.info.NeedAck {
		ack = &responder{s: s, id: j.info.AckID}
	}
	var reply parser.Arguments
	var err error
	switch {
	case h != nil:
		reply, err = h(ctx, s, j.args)
	case raw != nil:
		e := RawEvent{Name: j.info.Event, Args: j.args}
		if ack != nil {
			e.Ack = ack
		}
		err = raw(ctx, s, e)
	default:
		err = errNoHandler
	}

	res := EventResult{Result: EventResultOK, Err: err}
	code, message := "", "socketio: unhandled error"
	switch {
	case err == nil:
	case errors.Is(err, errNoHandler):
		res.Result, code = EventResultNoHandler, codeUnknownEvent
	case errors.As(err, new(decodeError)):
		res.Result, code = EventResultDecodeError, codeInvalidPayload
	default:
		res.Result, code, message = EventResultError, codeInternal, "socketio: handler error"
	}
	if err != nil {
		s.nsp.srv.log.Warn(message, "sid", j.info.Socket.SID, "nsp", s.nsp.name, "event", j.info.Event, "err", err)
	}
	if ack == nil {
		return res
	}
	switch {
	case err != nil:
		err = ack.respond(errorEnvelope(code))
	case h != nil:
		reply.Values = append([]json.RawMessage{json.RawMessage("null")}, reply.Values...)
		err = ack.respond(reply)
	}
	if err != nil && !errors.Is(err, errAlreadyAnswered) {
		s.nsp.srv.log.Debug("socketio: ack not sent", "sid", j.info.Socket.SID, "nsp", s.nsp.name, "event", j.info.Event, "err", err)
	}
	res.AckQueued = ack.sent()
	return res
}

// ackEnvelope is the first argument of an error-first acknowledgement that failed.
type ackEnvelope struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// errorEnvelope never carries the text of a handler error, which may be private.
func errorEnvelope(code string) parser.Arguments {
	text := map[string]string{
		codeInternal:       "internal error",
		codeInvalidPayload: "invalid payload",
		codeUnknownEvent:   "unknown event",
	}[code]
	b, _ := json.Marshal(ackEnvelope{Code: code, Message: text})
	return parser.Arguments{Values: []json.RawMessage{b}}
}

var errAlreadyAnswered = errors.New("socketio: the event was already acknowledged")

// responder answers one event at most once.
type responder struct {
	s  *Socket
	id uint64

	mu       sync.Mutex
	answered bool
}

// Respond implements RawAck.
func (r *responder) Respond(ctx context.Context, args parser.Arguments) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return r.respond(args)
}

func (r *responder) respond(args parser.Arguments) error {
	p, err := parser.AckPacket(r.s.nsp.name, r.id, args)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.answered {
		return errAlreadyAnswered
	}
	if err := r.s.sendPacket(p); err != nil {
		return err
	}
	r.answered = true
	return nil
}

func (r *responder) sent() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.answered
}

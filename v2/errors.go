package socketio

import "errors"

// ErrNotImplemented is returned by the declared operations that have no runtime yet:
// Event.HandleClient and AckEvent.HandleClient, which need the v2 client. They have no
// effect.
var ErrNotImplemented = errors.New("socketio: not implemented")

// Sentinel errors of the runtime contract (roadmap 2.3), matched with errors.Is.
var (
	// ErrNamespaceClosed is returned by Server.Namespace once shutdown has begun, and
	// by a creation whose factory returned after shutdown began.
	ErrNamespaceClosed = errors.New("socketio: namespace closed")

	// ErrAckTimeout ends an emit-with-ack when Options.AckTimeout, not the caller's
	// context, expired.
	ErrAckTimeout = errors.New("socketio: ack timeout")

	// ErrWriteBufferFull reports an outbound queue overflow.
	ErrWriteBufferFull = errors.New("socketio: write buffer full")

	// ErrSocketClosed ends every pending ack when the socket disconnects.
	ErrSocketClosed = errors.New("socketio: socket closed")

	// ErrTooManyPendingAcks rejects an emit-with-ack past Options.MaxPendingAcks.
	ErrTooManyPendingAcks = errors.New("socketio: too many pending acks")

	// ErrMessageTooLarge rejects a message past Options.MaxEventBytes.
	ErrMessageTooLarge = errors.New("socketio: message too large")

	// ErrTooManyAttachments rejects a message past Options.MaxAttachments.
	ErrTooManyAttachments = errors.New("socketio: too many attachments")

	// ErrAckIDExhausted rejects new ack requests once the IDs of an Engine.IO
	// connection reached the JavaScript safe integer maximum (2^53-1).
	ErrAckIDExhausted = errors.New("socketio: ack ID space exhausted")
)

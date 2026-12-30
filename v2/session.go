package socketio

import (
	"context"
	"errors"
	"io"
	"math"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// The reasons for which this layer ends a socket (docs/ROADMAP.md, 2.3 Disconnect
// reasons). The sockets of a session that Engine.IO ended get its engineio.CloseReason.
const (
	reasonTransportClose   = string(engineio.CloseTransportClose)
	reasonTransportError   = string(engineio.CloseTransportError)
	reasonParseError       = string(engineio.CloseParseError)
	reasonShutdown         = string(engineio.CloseServerShuttingDown)
	reasonWriteBufferFull  = "write buffer full"
	reasonServerDisconnect = "server namespace disconnect"
	reasonClientDisconnect = "client namespace disconnect"
)

// Violations of the state of a namespace (docs/ROADMAP.md, 2.3 Packets by state).
var (
	errBeforeConnect = errors.New("socketio: packet before the first CONNECT")
	errConnected     = errors.New("socketio: CONNECT for a connected namespace")
	errNotConnected  = errors.New("socketio: DISCONNECT for a namespace that is not connected")
	errConnectError  = errors.New("socketio: CONNECT_ERROR from a client")
)

// errInvalidNamespace answers a CONNECT to an unknown namespace with the text of Node.
var errInvalidNamespace = errors.New("Invalid namespace") //nolint:staticcheck // the wire text of Node

// invalidNamespace is the payload of that CONNECT_ERROR.
const invalidNamespace = `{"message":"Invalid namespace"}`

// loggedName bounds the bytes of a namespace name that the peer chose in a log record.
const loggedName = 256

// engineConn is what engineio.Server.Accept returns.
type engineConn interface {
	engineio.Conn
	engineio.BatchWriter
	engineio.Lifecycle
}

type sessionState int

const (
	// sessionOpen: packets are handled, sockets connect and send.
	sessionOpen sessionState = iota
	// sessionDraining: the sockets have ended or are being ended, an inbound packet is
	// dropped and closes nothing, and the writer sends what is queued and then ends the
	// session.
	sessionDraining
	// sessionClosed: the queue is discarded and the transport is closed or being closed.
	sessionClosed
)

// session is one Engine.IO session: its reader, its writer, its outbound queue and its
// namespace sockets. The state moves forward only, from open to closed directly or through
// draining.
//
// Lock order: Socket.mu, the locks of an adapter, session.mu, outbound.mu. Server.mu is
// taken alone. Nothing of the application runs under these locks, except the four adapter
// methods that the Adapter documentation names, which run under Socket.mu.
//
// A log handler is the only code of the application that runs on the reader. One that blocks
// delays the heartbeat of its session (Options.Logger).
type session struct {
	srv    *Server
	conn   engineConn // its HandshakeRequest is the request that opened the session
	ctx    context.Context
	cancel context.CancelFunc
	out    *outbound
	done   chan struct{} // closed once the sockets have ended and the transport is closed

	greeted bool // a CONNECT arrived; only the reader uses it

	mu      sync.Mutex
	state   sessionState
	reason  string             // of the end, "" while open; the first cause
	sockets map[string]*Socket // by namespace; a socket leaves once it has ended
}

func newSession(srv *Server, conn engineConn) *session {
	ses := &session{
		srv: srv, conn: conn,
		out:     newOutbound(srv.opts.OutboundQueueGroups, srv.opts.OutboundQueueBytes),
		done:    make(chan struct{}),
		sockets: make(map[string]*Socket),
	}
	ses.ctx, ses.cancel = context.WithCancel(conn.LifetimeContext())
	return ses
}

// end closes the session for reason and discards its queue. It is the only function that
// closes a session. The first cause wins: the reason of a drain, then the one Engine.IO has
// recorded, then reason. When end returns, every socket of the session has ended, those
// that another goroutine was ending included.
//
// It reports whether this call ended the session for reason, so that one caller logs it. A
// parse error does not end a draining session. The caller holds no lock.
func (ses *session) end(reason string) bool {
	ses.mu.Lock()
	if ses.state == sessionDraining && reason == reasonParseError {
		ses.mu.Unlock()
		return false
	}
	first, own := ses.state != sessionClosed, ses.settle(reason)
	ses.state = sessionClosed
	ses.mu.Unlock()

	ses.out.close()
	ses.endSockets()
	if !first {
		return false
	}
	ses.cancel()
	if reason == reasonWriteBufferFull {
		reason = string(engineio.CloseForced)
	}
	if err := ses.conn.CloseWithReason(reason); err != nil {
		ses.srv.log.Debug("socketio: session close failed", "sid", ses.conn.ID(), "err", err)
	}
	ses.srv.forget(ses)
	close(ses.done)
	return own
}

// drain ends the sockets of an open session for reason, without a DISCONNECT, and lets the
// writer close the session once the queue is written, or closes it at once when nothing is
// queued. It returns when the sockets have ended. The caller holds no lock.
func (ses *session) drain(reason string) {
	ses.mu.Lock()
	drained := false
	if ses.state == sessionOpen {
		ses.settle(reason)
		ses.state = sessionDraining
		drained = ses.out.seal()
	}
	ses.mu.Unlock()

	if drained {
		ses.end(reason)
		return
	}
	ses.endSockets()
}

// settle records the reason of the end unless there is one, and reports whether it is
// reason. mu is held.
func (ses *session) settle(reason string) bool {
	if ses.reason != "" {
		return false
	}
	if cause := ses.conn.CloseReason(); cause != "" {
		ses.reason = cause
		return false
	}
	ses.reason = reason
	return true
}

// endSockets ends the sockets of a session that registers no more of them. A socket leaves
// the map after it has left the adapter, so one that another goroutine is ending is found
// here and waited for.
func (ses *session) endSockets() {
	ses.mu.Lock()
	reason := ses.reason
	open := make([]*Socket, 0, len(ses.sockets))
	for _, s := range ses.sockets {
		open = append(open, s)
	}
	ses.mu.Unlock()
	for _, s := range open {
		s.end(reason, false)
	}
}

// fail ends the session because of err, which concerns the namespace nsp ("" when it is not
// known), and logs err unless the session had already ended.
func (ses *session) fail(reason, nsp string, err error) {
	if !ses.end(reason) {
		return
	}
	args := []any{"sid", ses.conn.ID()}
	if nsp != "" {
		args = append(args, "nsp", clip(nsp, loggedName))
	}
	ses.srv.log.Warn("socketio: unhandled error", append(args, "err", err)...)
}

// register makes s the socket of its namespace.
func (ses *session) register(s *Socket) error {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.state != sessionOpen {
		return ErrSocketClosed
	}
	if ses.sockets[s.nsp.name] != nil {
		return errConnected
	}
	ses.sockets[s.nsp.name] = s
	return nil
}

// release frees the namespace of s and queues farewell, if any, in one step: a CONNECT that
// the client sends on reading the farewell finds the namespace free, and no packet of the
// next socket precedes the farewell of s.
func (ses *session) release(s *Socket, farewell *group) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	delete(ses.sockets, s.nsp.name)
	if farewell != nil {
		ses.out.pushFarewell(*farewell)
	}
}

// read is the only reader of the connection. It runs until the connection ends, also while
// the session drains, because the heartbeat needs it. It never waits for a sender, the
// writer or a socket's user.
func (ses *session) read() {
	assembler, err := parser.NewAssembler(ses.srv.limits)
	if err != nil { // Options.Normalize admits no such limit
		ses.fail(reasonParseError, "", err)
		return
	}
	var expiry *time.Timer // of the binary message being assembled
	defer func() {
		if expiry != nil {
			expiry.Stop()
		}
	}()
	for {
		ft, data, err := ses.next()
		if err != nil {
			ses.end(reasonTransportClose) // Engine.IO has recorded the actual reason
			return
		}
		var p parser.Packet
		var complete bool
		if ft == frame.Binary {
			p, complete, err = assembler.Binary(data)
		} else {
			p, complete, err = assembler.Text(data)
		}
		deadline, pending := assembler.Deadline()
		if !pending && expiry != nil {
			expiry.Stop()
			expiry = nil
		} else if pending && expiry == nil {
			expiry = time.AfterFunc(time.Until(deadline), func() {
				ses.fail(reasonParseError, "", parser.ErrAttachmentTimeout)
			})
		}
		if complete {
			err = ses.handle(p)
		}
		if err != nil {
			// The next read then fails, unless the session drains: it drops this packet.
			ses.fail(reasonParseError, p.Namespace, limitError(err))
		}
	}
}

// next returns the next message, cut one byte above Options.MaxEventBytes, which is enough
// for the parser to reject it. No message reaches the largest int64, so that limit needs no
// byte above it.
func (ses *session) next() (frame.Type, []byte, error) {
	ft, r, err := ses.conn.NextReader()
	if err != nil {
		return 0, nil, err
	}
	limit := int64(ses.srv.opts.MaxEventBytes)
	if limit < math.MaxInt64 {
		limit++
	}
	data, err := io.ReadAll(io.LimitReader(r, limit))
	return ft, data, errors.Join(err, r.Close())
}

// handle does what the state of the namespace of p on this session demands. An error is a
// violation of the protocol, which closes the session with a parse error.
func (ses *session) handle(p parser.Packet) error {
	if p.Type == parser.Connect {
		ses.greeted = true
		return ses.connect(p)
	}
	ses.mu.Lock()
	state, s := ses.state, ses.sockets[p.Namespace]
	ses.mu.Unlock()
	switch {
	case state != sessionOpen:
		return nil
	case s == nil && !ses.greeted:
		return errBeforeConnect
	case p.Type == parser.ConnectError: // only a server sends it; Node closes the session too
		return errConnectError
	case s == nil && p.Type == parser.Disconnect:
		return errNotConnected
	case s == nil: // it may have crossed the DISCONNECT of the server
		ses.dropped(p)
	case p.Type == parser.Disconnect:
		// The client answers an end that the server has begun as it answers a finished one:
		// it ignores the ack of a CONNECT that follows, so no socket may open for it.
		if !s.end(reasonClientDisconnect, false) {
			return errNotConnected
		}
	default:
		s.receive(p)
	}
	return nil
}

// dropped logs a packet that has no receiver.
func (ses *session) dropped(p parser.Packet) {
	ses.srv.log.Debug("socketio: packet dropped",
		"sid", ses.conn.ID(), "nsp", clip(p.Namespace, loggedName), "type", p.Type.String())
}

// connect answers the CONNECT p. The socket connects at once, on the reader, because a
// namespace has no callbacks that could reject it.
func (ses *session) connect(p parser.Packet) error {
	n, open := ses.srv.lookup(p.Namespace)
	if !open {
		// Shutdown has begun and may not have reached this session. It drains from here
		// on, or a DISCONNECT that follows the dropped CONNECT would be a violation.
		ses.drain(reasonShutdown)
		return nil
	}
	if n == nil {
		ses.refuse(p.Namespace)
		return nil
	}
	err := newSocket(n, ses).open()
	switch {
	case errors.Is(err, errConnected):
		return err
	case errors.Is(err, ErrWriteBufferFull):
		ses.fail(reasonWriteBufferFull, n.name, err)
	}
	return nil
}

// refuse answers a CONNECT to the unknown namespace nsp and logs it.
func (ses *session) refuse(nsp string) {
	g, err := encodeControl(parser.ConnectError, nsp, []byte(invalidNamespace))
	if err == nil {
		err = ses.out.push(g)
	}
	switch {
	case err == nil:
		ses.srv.log.Warn("socketio: unhandled error",
			"sid", ses.conn.ID(), "nsp", clip(nsp, loggedName), "err", errInvalidNamespace)
	case !errors.Is(err, ErrSocketClosed): // else the session drains or has ended
		ses.fail(reasonWriteBufferFull, nsp, err)
	}
}

// write is the only writer of messages on the connection. It ends a draining session once
// the queue is written.
func (ses *session) write() {
	for ses.out.wait() {
		if err := ses.writeQueued(); err != nil {
			// Engine.IO has recorded the reason, unless the transport refuses the message.
			// The client may then have a part of its group, so the session cannot go on.
			ses.fail(reasonTransportError, "", err)
			return
		}
	}
	ses.mu.Lock()
	state, reason := ses.state, ses.reason
	ses.mu.Unlock()
	if state == sessionDraining { // else the goroutine that closed the queue ends the session
		ses.end(reason)
	}
}

// writeQueued writes queued groups and returns their budget. On polling it writes the
// groups that are queued when the client polls, up to pollingBody, in the response to that
// poll. On websocket it writes one group.
func (ses *session) writeQueued() error {
	var groups []group
	defer func() { ses.out.done(groups) }()
	_, err := ses.conn.WriteBatch(func() []payload.Packet {
		groups = ses.out.take(pollingBody)
		return messages(groups)
	})
	if err != errors.ErrUnsupported { // the value itself: a failed write may wrap it
		return err
	}
	groups = ses.out.take(0)
	for _, m := range messages(groups) {
		if err := ses.writeMessage(m); err != nil {
			return err
		}
	}
	return nil
}

func (ses *session) writeMessage(m payload.Packet) error {
	w, err := ses.conn.NextWriter(m.Frame)
	if err != nil {
		return err
	}
	if _, err = w.Write(m.Data); err != nil {
		_ = w.Close() // returns the same error
		return err
	}
	return w.Close()
}

// clip returns s when it has at most n bytes, else its longest prefix of whole characters
// within n bytes.
func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// Disconnect reasons that the Socket.IO layer adds to those of Engine.IO; the names are
// those of the Node server.
const (
	reasonServerDisconnect = "server namespace disconnect"
	reasonClientDisconnect = "client namespace disconnect"
	reasonForcedClose      = "forced close"
	reasonShutdown         = "server shutting down"
	reasonParseError       = "parse error"
	reasonTransportClose   = "transport close"
)

// session is one Engine.IO session: its reader, its writer and its namespace sockets.
type session struct {
	srv    *Server
	conn   engineio.Conn
	ctx    context.Context
	cancel context.CancelFunc
	out    *outbound
	// The peer address and the start of the session, for snapshots.
	address string
	started time.Time

	mu       sync.Mutex
	ended    bool
	sockets  map[string]*Socket  // connected sockets by namespace
	connects map[string]struct{} // namespaces with a CONNECT task
	tasks    int                 // CONNECT tasks whose middleware has not returned
	lastAck  uint64              // IDs start at 0, as in Node; this is the next one
}

func newSession(srv *Server, conn engineio.Conn) *session {
	parent := context.Background()
	if c, ok := conn.(interface{ LifetimeContext() context.Context }); ok {
		parent = c.LifetimeContext()
	}
	ses := &session{
		srv: srv, conn: conn, address: fmt.Sprint(conn.RemoteAddr()), started: time.Now(),
		out:      newOutbound(srv.opts.OutboundQueueGroups, srv.opts.OutboundQueueBytes),
		sockets:  make(map[string]*Socket),
		connects: make(map[string]struct{}),
	}
	ses.ctx, ses.cancel = context.WithCancel(parent)
	return ses
}

// close closes the transport and discards the outbound queue. The reader then ends the
// sockets. It does not block on the peer and may be called with a socket lock held.
func (ses *session) close(reason string) {
	ses.out.close()
	go func() {
		var err error
		if c, ok := ses.conn.(interface{ CloseWithReason(string) error }); ok {
			err = c.CloseWithReason(reason)
		} else {
			err = ses.conn.Close()
		}
		if err != nil {
			ses.srv.log.Debug("socketio: session close failed", "sid", ses.conn.ID(), "err", err)
		}
	}()
}

func (ses *session) reason() string {
	if c, ok := ses.conn.(interface{ CloseReason() string }); ok {
		if r := c.CloseReason(); r != "" {
			return r
		}
	}
	return reasonTransportClose
}

// endSockets ends every socket and refuses new ones.
func (ses *session) endSockets(reason string) {
	ses.mu.Lock()
	ses.ended = true
	open := make([]*Socket, 0, len(ses.sockets))
	for _, s := range ses.sockets {
		open = append(open, s)
	}
	ses.mu.Unlock()
	ses.cancel() // also ends the sockets still in their CONNECT task
	for _, s := range open {
		s.end(reason)
	}
}

// read is the only reader of the connection. It runs no user code and does not block on
// a handler queue.
func (ses *session) read() {
	defer ses.srv.running.Done()
	err := ses.readPackets()
	if err != nil {
		ses.srv.log.Warn("socketio: invalid packet", "sid", ses.conn.ID(), "err", err)
		ses.close(reasonParseError)
	}
	ses.out.close()
	reason := reasonParseError
	if err == nil {
		reason = ses.reason()
	}
	ses.endSockets(reason)
	ses.srv.forget(ses)
}

// readPackets returns nil when the connection ended and an error when the peer broke
// the protocol.
func (ses *session) readPackets() error {
	assembler, err := parser.NewAssembler(ses.srv.limits)
	if err != nil {
		return err
	}
	limit := int64(ses.srv.opts.MaxEventBytes)
	var expiry *time.Timer // of the binary message being assembled
	defer func() {
		if expiry != nil {
			expiry.Stop()
		}
	}()
	for {
		ft, r, err := ses.conn.NextReader()
		if err != nil {
			return nil
		}
		data, err := io.ReadAll(io.LimitReader(r, limit+1))
		if cerr := r.Close(); err != nil || cerr != nil {
			return nil
		}
		if int64(len(data)) > limit {
			return ErrMessageTooLarge
		}
		var p parser.Packet
		var complete bool
		if ft == frame.Binary {
			p, complete, err = assembler.Binary(data)
		} else {
			p, complete, err = assembler.Text(data)
		}
		if err != nil {
			return err
		}
		if deadline, pending := assembler.Deadline(); !pending && expiry != nil {
			expiry.Stop()
			expiry = nil
		} else if pending && expiry == nil {
			expiry = time.AfterFunc(time.Until(deadline), func() { ses.close(reasonParseError) })
		}
		if !complete {
			continue
		}
		if err := ses.handle(p); err != nil {
			return err
		}
	}
}

func (ses *session) handle(p parser.Packet) error {
	if p.Type == parser.Connect {
		ses.connect(p)
		return nil
	}
	ses.mu.Lock()
	s := ses.sockets[p.Namespace]
	ses.mu.Unlock()
	if s == nil {
		// The socket may have been disconnected by the server while p was in flight.
		ses.srv.log.Debug("socketio: packet without a socket", "sid", ses.conn.ID(), "nsp", p.Namespace, "type", p.Type.String())
		return nil
	}
	switch p.Type {
	case parser.Disconnect:
		s.end(reasonClientDisconnect)
		return nil
	case parser.Event:
		return s.receive(p)
	case parser.Ack:
		args, err := parser.AckArguments(p)
		if err != nil {
			return err
		}
		s.resolve(*p.ID, args)
		return nil
	}
	return errors.New("socketio: unexpected packet " + p.Type.String())
}

// connect starts the CONNECT task of p or answers it with CONNECT_ERROR.
func (ses *session) connect(p parser.Packet) {
	info := SocketInfo{SID: ses.conn.ID(), Namespace: p.Namespace}
	refuse := func(err error) {
		ctx := ses.srv.hooks.ConnectStart(ses.ctx, info)
		ses.connectError(p.Namespace, err)
		ses.srv.hooks.ConnectEnd(ctx, info, err, 0)
	}
	n := ses.srv.lookup(p.Namespace)
	if n == nil {
		refuse(errInvalidNamespace)
		return
	}
	if !ses.srv.work() {
		refuse(ErrNamespaceClosed)
		return
	}
	ses.mu.Lock()
	_, busy := ses.connects[p.Namespace]
	_, connected := ses.sockets[p.Namespace]
	var err error
	switch {
	case ses.ended:
		err = ErrSocketClosed
	case busy || connected:
		err = errAlreadyConnected
	case ses.tasks >= ses.srv.opts.MaxConcurrentConnects:
		err = errTooManyConnects
	default:
		ses.connects[p.Namespace] = struct{}{}
		ses.tasks++
	}
	ses.mu.Unlock()
	if err != nil {
		ses.srv.workers.Done()
		refuse(err)
		return
	}
	go func() {
		defer ses.srv.workers.Done()
		newSocket(n, ses).connect(p.Data)
	}()
}

// The messages of the CONNECT_ERROR packets the server sends on its own. The first is
// that of the Node server.
var (
	errInvalidNamespace = errors.New("Invalid namespace") //nolint:staticcheck // the wire text of Node
	errAlreadyConnected = errors.New("already connected to the namespace")
	errTooManyConnects  = errors.New("too many concurrent connects")
)

func (ses *session) connectError(nsp string, err error) {
	data, _ := json.Marshal(struct {
		Message string `json:"message"`
	}{err.Error()})
	g, gerr := encodeGroup(parser.Packet{Type: parser.ConnectError, Namespace: nsp, Data: data}, ses.srv.limits)
	if gerr == nil {
		gerr = ses.checkOverflow(ses.out.push(g), SocketInfo{SID: ses.conn.ID(), Namespace: nsp})
	}
	if gerr != nil {
		ses.srv.log.Debug("socketio: connect error not sent", "sid", ses.conn.ID(), "nsp", nsp, "err", gerr)
	}
}

// release frees the CONNECT slot of nsp.
func (ses *session) release(nsp string) {
	ses.mu.Lock()
	delete(ses.connects, nsp)
	ses.tasks--
	ses.mu.Unlock()
}

// add registers a socket whose CONNECT succeeded; false when the session has ended.
func (ses *session) add(s *Socket) bool {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.ended {
		return false
	}
	ses.sockets[s.nsp.name] = s
	return true
}

func (ses *session) remove(s *Socket) {
	ses.mu.Lock()
	if ses.sockets[s.nsp.name] == s {
		delete(ses.sockets, s.nsp.name)
	}
	ses.mu.Unlock()
}

func (ses *session) nextAck() (uint64, error) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.lastAck > parser.MaxID {
		return 0, ErrAckIDExhausted
	}
	id := ses.lastAck
	ses.lastAck++
	return id, nil
}

// checkOverflow returns err. A full outbound queue closes the session, as the contract
// of Options.OutboundQueueGroups states.
func (ses *session) checkOverflow(err error, info SocketInfo) error {
	if errors.Is(err, ErrWriteBufferFull) {
		ses.srv.log.Warn("socketio: unhandled error", "sid", info.SID, "nsp", info.Namespace, "err", err)
		ses.srv.hooks.WriteBufferFull(ses.ctx, info)
		ses.close(reasonForcedClose)
	}
	return err
}

// write is the only writer of messages on the connection.
func (ses *session) write() {
	defer ses.srv.running.Done()
	for ses.out.wait() {
		if err := ses.writeQueued(); err != nil {
			ses.close(reasonForcedClose) // the transport recorded its own reason first
			return
		}
	}
}

// writeQueued writes queued groups and returns their budget. On polling it writes, as Node
// does, every group that is queued when the client polls, in the response to that poll. On
// websocket it writes one group, so that the budget of each returns as soon as it is sent.
func (ses *session) writeQueued() error {
	var groups []group
	err := errors.ErrUnsupported
	if b, ok := ses.conn.(engineio.BatchWriter); ok {
		_, err = b.WriteBatch(func() []payload.Packet {
			groups = ses.out.take(true)
			return packets(groups)
		})
	}
	if err == errors.ErrUnsupported { // the value itself: a failed write may wrap it
		groups, err = ses.out.take(false), nil
		for _, p := range packets(groups) {
			if err = ses.writeFrame(p.Frame, p.Data); err != nil {
				break
			}
		}
	}
	ses.out.done(groups)
	return err
}

// packets returns the messages of groups: each envelope is followed by its attachments.
func packets(groups []group) []payload.Packet {
	n := len(groups)
	for _, g := range groups {
		n += len(g.attachments)
	}
	ps := make([]payload.Packet, 0, n)
	for _, g := range groups {
		ps = append(ps, payload.Packet{Frame: frame.String, Type: packet.MESSAGE, Data: g.text})
		for _, b := range g.attachments {
			ps = append(ps, payload.Packet{Frame: frame.Binary, Type: packet.MESSAGE, Data: b})
		}
	}
	return ps
}

func (ses *session) writeFrame(ft frame.Type, b []byte) error {
	w, err := ses.conn.NextWriter(ft)
	if err != nil {
		return err
	}
	_, err = w.Write(b)
	return errors.Join(err, w.Close())
}

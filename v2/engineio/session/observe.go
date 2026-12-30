package session

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

func init() {
	internal.Observe = func(s io.Closer, h *internal.SessionHooks, hs internal.Handshake) { s.(*Session).setHooks(h, hs) }
	internal.StartUpgrade = func(s io.Closer, to string) bool { return s.(*Session).startUpgrade(to) }
	internal.EndUpgrade = func(s io.Closer, err error) { s.(*Session).endUpgrade(err) }
}

// setHooks gives the session the hooks of its server and hs, the request that opens it. The
// opening is its first step (beginStep); InitSession ends it.
func (s *Session) setHooks(h *internal.SessionHooks, hs internal.Handshake) {
	s.setHandshake(hs.Ctx, hs.Request)
	s.hooks, s.opening = h, hs
	s.remoteAddr = internal.Bound(hs.Request.RemoteAddr)
	s.stepping = true
	s.in, s.out = flow{s: s, always: h.ReadsPackets}, flow{s: s, out: true, always: h.WritesPackets}
	if h.Redact != nil {
		trace := h.Log.Enabled(s.lifetime, logger.LevelTrace)
		s.in.redacts, s.out.redacts = trace || h.ReadsPackets, trace || h.WritesPackets
	}
	s.first = sink{&s.out, s.transport}
	setSink(s.conn, &s.first)
}

func setSink(conn transport.Conn, to *sink) {
	if c, ok := conn.(internal.PacketSource); ok {
		c.SetPacketSink(to)
	}
}

// info returns what identifies the session in a hook now.
func (s *Session) info() internal.SessionInfo { return s.infoOn(s.Transport()) }

func (s *Session) infoOn(transport string) internal.SessionInfo {
	return internal.SessionInfo{SID: s.ID(), Transport: transport, RemoteAddr: s.remoteAddr}
}

// A step is the opening of the session or an upgrade: a part of its life with a hook at both
// ends. Steps follow one another, and the close of the session is reported after the step in
// progress, so that an observer can count sessions by transport.

// beginStep starts a step once the one before it has ended, or reports false when the session
// is closed by then.
func (s *Session) beginStep() bool {
	s.upgradeLocker.Lock()
	defer s.upgradeLocker.Unlock()
	for s.stepping {
		if s.stepped == nil {
			s.stepped = make(chan struct{})
		}
		stepped := s.stepped
		s.upgradeLocker.Unlock()
		<-stepped
		s.upgradeLocker.Lock()
	}
	s.stepping = !s.closed
	return s.stepping
}

// endStep ends the step in progress and reports a close of the session that came during it. The
// caller does not hold the lock.
func (s *Session) endStep() {
	s.upgradeLocker.Lock()
	s.stepping = false
	if s.stepped != nil {
		close(s.stepped)
		s.stepped = nil
	}
	ended := s.closed && !s.opened.IsZero() && !s.reported
	s.reported = s.reported || ended
	s.upgradeLocker.Unlock()
	if ended {
		s.reportClose()
	}
}

// reportClose calls the SessionClose hook, once in the life of an opened session. A session that
// no server created writes the close record instead. The caller does not hold the lock.
func (s *Session) reportClose() {
	if s.hooks == nil {
		s.logClose()
		return
	}
	c := s.cause.Load()
	s.hooks.SessionClose(s.LifetimeContext(), s.info(), c.reason, c.err, s.lasted)
}

// reportOpen ends the handshake and calls the SessionOpen hook, whose context becomes that of
// the session. A session that no server created writes the open record instead.
func (s *Session) reportOpen(conn transport.Conn) {
	if s.hooks == nil {
		logOpen(s.logger(), conn)
		return
	}
	s.hooks.HandshakeEnd(s.opening, s.info(), internal.HandshakeOK, nil)
	s.observed = s.lifetime
	if ctx := s.hooks.SessionOpen(s.lifetime, s.info()); ctx != s.lifetime {
		s.observed = context.WithoutCancel(ctx)
	}
	s.open.Store(true)
}

// startUpgrade starts the step of an upgrade to transport to. See internal.StartUpgrade.
func (s *Session) startUpgrade(to string) bool {
	if s.hooks == nil {
		return true
	}
	if !s.beginStep() {
		return false
	}
	returned := false
	defer func() {
		if !returned { // a panic of the hook, which net/http can recover
			s.endStep()
		}
	}()
	s.up.from, s.up.to = s.Transport(), to
	s.up.ctx = s.hooks.UpgradeStart(s.LifetimeContext(), s.info(), s.up.from, to)
	s.up.started = true
	returned = true
	return true
}

// endUpgrade ends the step of the upgrade, whose failure is err.
func (s *Session) endUpgrade(err error) {
	if s.hooks == nil {
		return
	}
	defer s.endStep()
	up := s.up
	s.up = upgradeStep{}
	s.hooks.UpgradeEnd(up.ctx, s.info(), up.from, up.to, err)
}

// upgradeStep is the upgrade that is the step in progress, which alone uses it.
type upgradeStep struct {
	ctx      context.Context // of UpgradeStart
	from, to string
	started  bool
}

// The failures of an upgrade that no transport error explains.
var (
	errUpgradeClosed  = errors.New("session closed during the upgrade")
	errUpgradePacket  = errors.New("unexpected packet during the upgrade")
	errUpgradeSource  = errors.New("the transport cannot be upgraded from")
	errUpgradeExpired = expiredError{}
)

type expiredError struct{}

func (expiredError) Error() string        { return "upgrade timeout" }
func (expiredError) Is(target error) bool { return target == os.ErrDeadlineExceeded }

// flow hands the packets of one direction of the session to its hook, in their order and without
// a lock. Packets enter it under the lock that orders them, if there is one; the goroutine that
// has written or read a packet then calls the hook for all that wait. When another one is doing
// that, it leaves its packet there, so that a hook can write to the session.
type flow struct {
	s       *Session
	out     bool
	always  bool // the application has a hook for the direction
	redacts bool // the redactor gets every packet; decided when the session opens

	active atomic.Bool // on, as of the last call: read under the locks of a connection

	mu      sync.Mutex // guards the fields below; nothing is called under it
	waiting []flowPacket
	next    int           // the first of waiting that is not delivered
	busy    bool          // a goroutine delivers
	room    chan struct{} // closed when no more than flowRoom packets wait; nil without a waiter
}

type flowPacket struct {
	internal.PacketInfo
	transport string
	payload   []byte // only for the redactor
}

const (
	// flowRoom is the number of packets that wait for a slow hook before the goroutines that
	// add more wait too, each at most flowPause for a packet. The bound in time is for a hook
	// that itself writes that many packets, for which nobody else makes room.
	flowRoom  = 64
	flowPause = time.Second
	// flowShare is the number of packets that a goroutine delivers before another one takes
	// over: the packets of others must not hold a writer forever.
	flowShare = 256
)

// on reports whether something observes the packets of the flow. It can call the log handler, so
// the caller holds no lock.
func (f *flow) on() bool {
	if f.s == nil { // no server created the session
		return false
	}
	on := f.always || f.redacts || f.s.hooks.Log.Enabled(f.s.LifetimeContext(), logger.LevelTrace)
	if on != f.active.Load() {
		f.active.Store(on)
	}
	return on
}

// add queues a packet. data stays as it is, or is borrowed until add returns.
func (f *flow) add(transport string, ft frame.Type, pt packet.Type, data []byte, borrowed bool) {
	p := flowPacket{PacketInfo: internal.PacketInfo{Type: pt, Frame: ft, Bytes: len(data)}, transport: transport}
	if f.redacts {
		p.payload = data
		if borrowed {
			p.payload = bytes.Clone(data)
		}
	}
	f.addPacket(p)
}

func (f *flow) addPacket(p flowPacket) {
	f.mu.Lock()
	f.waiting = append(f.waiting, p)
	f.mu.Unlock()
}

// deliver calls the hook for the packets that wait, unless another goroutine does.
func (f *flow) deliver() {
	if !f.active.Load() {
		return
	}
	f.mu.Lock()
	if !f.busy {
		f.busy = true
		f.run()
		return
	}
	if len(f.waiting)-f.next <= flowRoom {
		f.mu.Unlock()
		return
	}
	if f.room == nil {
		f.room = make(chan struct{})
	}
	room := f.room
	f.mu.Unlock()
	pause := time.NewTimer(flowPause)
	defer pause.Stop()
	select {
	case <-room:
	case <-pause.C:
	}
}

// run delivers packets and unlocks mu, which the caller holds and has set busy under.
func (f *flow) run() {
	for n := 0; f.next < len(f.waiting); n++ {
		if n == flowShare {
			f.mu.Unlock()
			go func() { f.mu.Lock(); f.run() }()
			return
		}
		p := f.waiting[f.next]
		f.waiting[f.next] = flowPacket{}
		f.next++
		if f.next == len(f.waiting) || 2*f.next >= cap(f.waiting) { // the queue may never empty
			n := copy(f.waiting, f.waiting[f.next:])
			clear(f.waiting[n:]) // keeps no payload
			f.waiting, f.next = f.waiting[:n], 0
		}
		if f.room != nil && len(f.waiting)-f.next <= flowRoom {
			close(f.room)
			f.room = nil
		}
		f.mu.Unlock()
		f.call(p)
		f.mu.Lock()
	}
	if cap(f.waiting) > 2*flowRoom { // after a long batch
		f.waiting, f.next = nil, 0
	}
	f.busy = false
	f.mu.Unlock()
}

// call calls the redactor and the hook. A panic of either is that of the caller; the packets
// after p wait for the next delivery.
func (f *flow) call(p flowPacket) {
	returned := false
	defer func() {
		if !returned {
			f.mu.Lock()
			f.busy = false
			f.mu.Unlock()
		}
	}()
	h, hook := f.s.hooks, f.s.hooks.PacketRead
	if f.out {
		hook = h.PacketWrite
	}
	if f.redacts {
		preview := h.Redact(f.s.ID(), f.out, p.PacketInfo, p.payload)
		n := min(len(preview), h.PreviewBytes)
		p.Preview = preview[:n:n]
	}
	hook(f.s.LifetimeContext(), f.s.infoOn(p.transport), p.PacketInfo)
	returned = true
}

// sink is the internal.PacketSink of a connection of the session.
type sink struct {
	f         *flow
	transport string
}

func (k *sink) Wrote(ft frame.Type, pt packet.Type, data []byte, borrowed bool) {
	if k.f.active.Load() {
		k.f.add(k.transport, ft, pt, data, borrowed)
	}
}

func (k *sink) Later() {
	if k.f.active.Load() {
		go k.f.deliver()
	}
}

// received reports the packet of r, read from a connection of the named transport, and returns
// its reader. The connections of this module know the payload of a packet; that of another one is
// read here.
func (s *Session) received(transport string, ft frame.Type, pt packet.Type, r io.ReadCloser) io.ReadCloser {
	if !s.in.on() {
		return r
	}
	var data []byte
	if p, ok := r.(interface{ PacketData() []byte }); ok {
		data = p.PacketData()
	} else {
		var err error
		data, err = io.ReadAll(r)
		r = &readPacket{Reader: bytes.NewReader(data), err: err, Closer: r}
	}
	s.in.add(transport, ft, pt, data, false)
	if s.pausable() {
		aside(s.in.deliver)
	} else {
		s.in.deliver()
	}
	return r
}

// pausable reports whether an upgrade can pause the connection of the session.
func (s *Session) pausable() bool {
	conn, _ := s.current()
	_, ok := conn.(Pauser)
	return ok
}

// aside calls f, which calls hooks, for a goroutine that reads the packets of a pausable session.
// The end of polling in an upgrade waits for that goroutine, and a hook that writes to the session
// then waits for the upgrade. The goroutine therefore waits for f no longer than flowPause.
func aside(f func()) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	pause := time.NewTimer(flowPause)
	defer pause.Stop()
	select {
	case <-done:
	case <-pause.C:
	}
}

// readPacket reads a packet that has been read from Closer, up to the error err.
type readPacket struct {
	*bytes.Reader
	err error
	io.Closer
}

func (r *readPacket) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err == io.EOF && r.err != nil {
		err = r.err
	}
	return n, err
}

// WriteTo hides that of Reader, which knows no err.
func (r *readPacket) WriteTo(w io.Writer) (int64, error) {
	n, err := r.Reader.WriteTo(w)
	if err == nil {
		err = r.err
	}
	return n, err
}

// writing returns w, the writer of a packet on conn, of the named transport. For a connection
// that is no internal.PacketSource it adds the packet to the flow when w has written it.
func (s *Session) writing(conn transport.Conn, transport string, ft frame.Type, pt packet.Type, w io.WriteCloser) io.WriteCloser {
	if !s.out.on() {
		return w
	}
	if _, ok := conn.(internal.PacketSource); ok {
		return w
	}
	return &packetCopy{WriteCloser: w, s: s, transport: transport, info: internal.PacketInfo{Type: pt, Frame: ft}}
}

type packetCopy struct {
	io.WriteCloser
	s         *Session
	transport string
	info      internal.PacketInfo
	payload   []byte
	closed    bool
}

func (w *packetCopy) Write(p []byte) (int, error) {
	n, err := w.WriteCloser.Write(p)
	w.info.Bytes += n
	if w.s.out.redacts {
		w.payload = append(w.payload, p[:n]...)
	}
	return n, err
}

func (w *packetCopy) Close() error {
	err := w.WriteCloser.Close()
	if !w.closed && (err == nil || !w.s.rejected(err)) {
		w.s.out.addPacket(flowPacket{PacketInfo: w.info, transport: w.transport, payload: w.payload})
	}
	w.closed = true
	return err
}

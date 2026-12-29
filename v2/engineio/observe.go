package engineio

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio/session"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

// withDefaults returns a copy of h in which every hook the server fires is set, so the
// fire points test neither the pointer nor the field. PacketRead, PacketWrite, PingSent
// and PongReceived are not fired and stay as given.
func (h *Hooks) withDefaults() *Hooks {
	var c Hooks
	if h != nil {
		c = *h
	}
	if c.HandshakeStart == nil {
		c.HandshakeStart = func(ctx context.Context, _ *http.Request) context.Context { return ctx }
	}
	if c.HandshakeEnd == nil {
		c.HandshakeEnd = func(context.Context, SessionInfo, HandshakeResult) {}
	}
	if c.RequestRejected == nil {
		c.RequestRejected = func(context.Context, *http.Request, string, error) {}
	}
	if c.SessionOpen == nil {
		c.SessionOpen = func(ctx context.Context, _ SessionInfo) context.Context { return ctx }
	}
	if c.SessionClose == nil {
		c.SessionClose = func(context.Context, SessionInfo, CloseReason, error, time.Duration) {}
	}
	if c.UpgradeStart == nil {
		c.UpgradeStart = func(ctx context.Context, _ SessionInfo, _, _ string) context.Context { return ctx }
	}
	if c.UpgradeEnd == nil {
		c.UpgradeEnd = func(context.Context, SessionInfo, string, string, error) {}
	}
	return &c
}

// handshake is the hook state of one request that opens a session. A nil handshake,
// that of any other request, ends without effect.
type handshake struct {
	hooks *Hooks
	ctx   context.Context
	info  SessionInfo
	start time.Time
}

func (s *Server) startHandshake(r *http.Request, transport string) *handshake {
	return &handshake{
		hooks: s.hooks,
		ctx:   s.hooks.HandshakeStart(r.Context(), r),
		info:  SessionInfo{Transport: transport, RemoteAddr: r.RemoteAddr},
		start: time.Now(),
	}
}

func (h *handshake) end(result string, err error) {
	if h == nil {
		return
	}
	h.hooks.HandshakeEnd(h.ctx, h.info, HandshakeResult{Result: result, Err: err, Duration: time.Since(h.start)})
}

// refuse logs and reports a request the server rejects. A handshake ends with result.
func (s *Server) refuse(h *handshake, r *http.Request, transport, reason, result string, err error) {
	s.reject(transport, r.RemoteAddr, reason, err)
	s.hooks.RequestRejected(r.Context(), r, reason, err)
	if err == nil {
		err = errors.New(reason)
	}
	h.end(result, err)
}

// observe connects ses to the hooks of the server. The context of the session keeps the
// values of the handshake request and drops its cancellation.
func (s *Server) observe(ses *session.Session, conn transport.Conn, h *handshake) {
	h.info.SID, h.info.RemoteAddr = ses.ID(), fmt.Sprint(conn.RemoteAddr())
	info := func() SessionInfo {
		i := h.info
		i.Transport = ses.Transport()
		return i
	}
	ses.SetLifetime(context.WithoutCancel(h.ctx))
	ses.Observe(&session.Observer{
		Opened: func() {
			h.end(HandshakeResultOK, nil)
			ses.SetLifetime(s.hooks.SessionOpen(ses.LifetimeContext(), info()))
		},
		Closed: func(reason string, err error, d time.Duration) {
			s.hooks.SessionClose(ses.LifetimeContext(), info(), CloseReason(reason), err, d)
		},
		UpgradeStart: func(from, to string) context.Context {
			return s.hooks.UpgradeStart(ses.LifetimeContext(), info(), from, to)
		},
		UpgradeEnd: func(ctx context.Context, from, to string, err error) {
			s.hooks.UpgradeEnd(ctx, info(), from, to, err)
		},
	})
}

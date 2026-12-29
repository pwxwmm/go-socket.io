package session

import (
	"context"
	"time"
)

// Observer receives the lifecycle of one session. Opened, Closed and the pair
// UpgradeStart and UpgradeEnd are called without a session lock held; Closed is called
// once, after Opened returned, and only for a session that opened. Every field must be
// set; a nil *Observer means no observer.
type Observer struct {
	Opened       func()
	Closed       func(reason string, err error, d time.Duration)
	UpgradeStart func(from, to string) context.Context
	UpgradeEnd   func(ctx context.Context, from, to string, err error)
}

// Observe installs o. It must be called before InitSession.
func (s *Session) Observe(o *Observer) { s.observer = o }

// SetLifetime sets the context LifetimeContext returns. The server sets it before it
// hands the session to Accept.
func (s *Session) SetLifetime(ctx context.Context) { s.lifetime.Store(&ctx) }

// LifetimeContext returns the context of the session: the values of the handshake
// request and of the SessionOpen hook, without the cancellation of the request. The
// session does not cancel it; its owner derives a cancellable child.
func (s *Session) LifetimeContext() context.Context {
	if ctx := s.lifetime.Load(); ctx != nil {
		return *ctx
	}
	return context.Background()
}

// CloseReason returns the first close cause observed, or "" while there is none.
func (s *Session) CloseReason() string {
	if c := s.cause.Load(); c != nil {
		return c.reason
	}
	return ""
}

// CloseWithReason closes the session as Close does and records reason, unless a close
// cause was observed before.
func (s *Session) CloseWithReason(reason string) error { return s.close(reason) }

// notifyClosed fires Closed. InitSession holds hookLocker from before the session opens
// until Opened returned, so a concurrent close reports after it.
func (s *Session) notifyClosed(c *closeCause, d time.Duration) {
	if s.observer == nil {
		return
	}
	s.hookLocker.Lock()
	defer s.hookLocker.Unlock()
	s.observer.Closed(c.reason, c.err, d)
}

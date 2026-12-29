package polling

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// errPollOverlap ends the session of a client that polls while another poll waits. The
// text is that of the Node server.
var errPollOverlap = errors.New("overlap from client")

type serverConn struct {
	*payload.Payload
	transport    *Transport
	maxPayload   int
	writeTimeout time.Duration // zero means no bound
	// writeDeadline is the UnixNano of the deadline of SetWriteDeadline; zero means none.
	writeDeadline atomic.Int64

	closed       atomic.Bool // Close was called: the session or the server ended it
	peerClosed   atomic.Bool // NextReader returned the CLOSE of the client
	reported     atomic.Bool // a poll answered the failure that ended the payload with a 500
	remoteHeader http.Header
	localAddr    Addr
	remoteAddr   Addr
	url          url.URL
}

func newServerConn(t *Transport, r *http.Request) *serverConn {
	maxPayload := t.MaxPayload
	if maxPayload <= 0 {
		maxPayload = payload.DefaultMaxPayload
	}

	// A response is not limited: maxPayload bounds what the server accepts. The
	// Go client reads a response under its own Transport.MaxPayload.
	return &serverConn{
		Payload:      payload.New(maxPayload, 0),
		transport:    t,
		maxPayload:   maxPayload,
		writeTimeout: internal.WriteTimeout(t.WriteTimeout),
		remoteHeader: r.Header,
		localAddr:    Addr{r.Host},
		remoteAddr:   Addr{r.RemoteAddr},
		url:          *r.URL,
	}
}

// Close closes the payload and records that the connection was closed, which
// lowers the log level of the polls that fail afterwards.
func (c *serverConn) Close() error {
	c.closed.Store(true)
	return c.Payload.Close()
}

// NextReader returns the next packet and records a CLOSE of the client.
func (c *serverConn) NextReader() (frame.Type, packet.Type, io.ReadCloser, error) {
	ft, pt, r, err := c.Payload.NextReader()
	if err == nil && pt == packet.CLOSE {
		c.peerClosed.Store(true)
	}
	return ft, pt, r, err
}

func (c *serverConn) URL() url.URL {
	return c.url
}

func (c *serverConn) LocalAddr() net.Addr {
	return c.localAddr
}

func (c *serverConn) RemoteAddr() net.Addr {
	return c.remoteAddr
}

func (c *serverConn) RemoteHeader() http.Header {
	return c.remoteHeader
}

func (c *serverConn) SetHeaders(w http.ResponseWriter, r *http.Request) {
	if strings.Contains(r.UserAgent(), ";MSIE") || strings.Contains(r.UserAgent(), "Trident/") {
		w.Header().Set("X-XSS-Protection", "0")
	}

	if c.transport.DisableCORS {
		return
	}

	// just in case the default behaviour gets changed and it has to handle an origin check
	checkOrigin := c.transport.CheckOrigin
	if checkOrigin == nil {
		checkOrigin = Default.CheckOrigin
	}

	if checkOrigin != nil && checkOrigin(r) {
		origin := r.Header.Get("Origin")
		if origin == "" {
			w.Header().Set("Access-Control-Allow-Origin", "*")
		} else {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Access-Control-Allow-Credentials", "true")
		}
	}
}

// SetWriteDeadline bounds the wait of NextWriter for a poll and the hand-over of a packet
// to it, as on the payload, and the write of each response body, where the earlier of it
// and WriteTimeout applies.
func (c *serverConn) SetWriteDeadline(t time.Time) error {
	var n int64
	if !t.IsZero() {
		n = t.UnixNano()
	}
	c.writeDeadline.Store(n)
	return c.Payload.SetWriteDeadline(t)
}

// bodyDeadline returns the deadline of a response body written from now on: the earlier
// of WriteTimeout from now and the deadline of SetWriteDeadline; the zero time means none.
func (c *serverConn) bodyDeadline() time.Time {
	var d time.Time
	if c.writeTimeout > 0 {
		d = time.Now().Add(c.writeTimeout)
	}
	if n := c.writeDeadline.Load(); n != 0 && (d.IsZero() || n < d.UnixNano()) {
		d = time.Unix(0, n)
	}
	return d
}

// progressWriter writes a response body with its Content-Length, flushes it and records
// whether a write was attempted. When the deadline of c.bodyDeadline passes during the
// write and flush, or has passed before them, it sets a write deadline in the past
// through http.ResponseController, which fails them at once, so that a body whose bound
// has passed is never sent. A deadline in the past only brings the end of the write
// forward: a deadline net/http derived from http.Server.WriteTimeout still applies when
// it is earlier. A ResponseWriter that does not support SetWriteDeadline
// (http.ErrNotSupported) leaves the write unbounded.
type progressWriter struct {
	w     http.ResponseWriter
	c     *serverConn
	wrote bool
}

func (p *progressWriter) Write(b []byte) (int, error) {
	rc := http.NewResponseController(p.w)
	d := p.c.bodyDeadline()
	if left := time.Until(d); !d.IsZero() && left <= 0 {
		// The bound has already passed. The timer would race the write, which a
		// short body wins: fail the write before it starts.
		_ = rc.SetWriteDeadline(time.Unix(1, 0))
	} else if !d.IsZero() {
		var mu sync.Mutex
		done := false
		expire := time.AfterFunc(left, func() {
			mu.Lock()
			defer mu.Unlock()
			if !done { // the handler still owns the response
				_ = rc.SetWriteDeadline(time.Unix(1, 0))
			}
		})
		defer func() {
			mu.Lock()
			done = true
			mu.Unlock()
			expire.Stop()
		}()
	}
	if !p.wrote {
		p.w.Header().Set("Content-Length", strconv.Itoa(len(b)))
	}
	p.wrote = true
	n, err := p.w.Write(b)
	if err == nil {
		// Without the flush, net/http would write a short body after the handler,
		// outside the bound.
		if err = rc.Flush(); errors.Is(err, http.ErrNotSupported) {
			err = nil
		}
	}
	return n, err
}

func (c *serverConn) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// The session has ended but is still registered: the answer is that of an unknown sid,
	// as on the Node server, which deletes a closed client.
	if (r.Method == http.MethodGet || r.Method == http.MethodPost) && c.Payload.Closed() {
		c.SetHeaders(w, r)
		c.rejected(r, "unknown sid", slog.LevelDebug, nil)
		internal.WriteError(w, http.StatusBadRequest, internal.CodeUnknownSID)
		return
	}

	switch r.Method {
	case http.MethodOptions:
		c.SetHeaders(w, r)
		if !c.transport.DisableCORS {
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		}
		w.WriteHeader(200)

	case http.MethodGet:
		c.SetHeaders(w, r)
		c.servePoll(w, r)

	case http.MethodPost:
		c.SetHeaders(w, r)

		if err := checkContentType(r.Header.Get("Content-Type")); err != nil {
			logger.Log.Debug("engineio: unsupported content type", "err", err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		// An announced length over the limit is refused before a byte is read; an
		// unannounced or understated one is cut by the reader at the limit.
		if r.ContentLength > int64(c.maxPayload) {
			http.Error(w, payload.ErrTooLarge.Error(), http.StatusRequestEntityTooLarge)
			return
		}

		// The session's read deadline also bounds the body read.
		if d := c.Payload.ReadDeadline(); !d.IsZero() {
			if err := http.NewResponseController(w).SetReadDeadline(d); err != nil && !errors.Is(err, http.ErrNotSupported) {
				logger.Log.Debug("engineio: set body read deadline failed", "err", err)
			}
		}

		if err := c.Payload.FeedIn(r.Body); err != nil {
			logger.Log.Debug("engineio: post payload failed", "err", err)
			http.Error(w, err.Error(), postStatus(err))
			return
		}

		_, err := (&progressWriter{w: w, c: c}).Write([]byte("ok"))
		if err != nil {
			logger.Log.Debug("engineio: post answer failed", "err", err)
		}

	default:
		c.rejected(r, "bad method", slog.LevelWarn, nil)
		internal.WriteError(w, http.StatusBadRequest, internal.CodeBadRequest)
	}
}

// servePoll answers a poll with the packets of the session. A poll that waits when the
// session ends is answered with a last packet: NOOP when the client sent CLOSE, CLOSE
// otherwise. An overlapping poll and a poll whose client has gone end the session.
func (c *serverConn) servePoll(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", contentType)

	// FlushOutContext has returned, so the session writer no longer uses w. If it had
	// already started the response, a second one would corrupt it.
	pw := &progressWriter{w: w, c: c}
	err := c.Payload.FlushOutContext(r.Context(), pw)
	switch {
	case err == nil:

	case pw.wrote:
		logger.Log.Debug("engineio: poll response failed after it was started", "err", err)

	case errors.Is(err, payload.ErrOverlap):
		c.rejected(r, "flush", slog.LevelWarn, err)
		_ = c.Payload.Store("write", errPollOverlap)
		_ = c.Payload.Close()
		internal.WriteError(w, http.StatusBadRequest, internal.CodeBadRequest)

	case r.Context().Err() != nil:
		logger.Log.Debug("engineio: poll cancelled", "err", err)

	case c.Payload.Closed() && !c.writeExpired():
		last := packet.CLOSE
		if c.peerClosed.Load() {
			last = packet.NOOP
		}
		if _, err := pw.Write([]byte{last.StringByte()}); err != nil {
			logger.Log.Debug("engineio: last poll response failed", "err", err)
		}

	default:
		c.rejected(r, "flush", c.flushLevel(err), err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// writeExpired reports whether the deadline of SetWriteDeadline has passed.
func (c *serverConn) writeExpired() bool {
	n := c.writeDeadline.Load()
	return n != 0 && n <= time.Now().UnixNano()
}

// flushLevel is the level at which a poll that failed with err is logged: DEBUG when
// the connection was closed or an earlier poll already reported the failure that
// ended the payload, WARN for the first report of that failure and for a failure of
// this poll only, such as an overlapping poll.
func (c *serverConn) flushLevel(err error) slog.Level {
	// A payload ends with io.EOF only through Close, which sets closed first.
	if c.closed.Load() {
		return slog.LevelDebug
	}
	// Store with a nil error stores nothing: it returns the failure that ended the
	// payload, or nil.
	ended := c.Payload.Store("", nil)
	if ended == nil || !errors.Is(err, ended) {
		return slog.LevelWarn // this poll failed alone
	}
	if c.reported.CompareAndSwap(false, true) {
		return slog.LevelWarn // the first report of the failure that ended the payload
	}
	return slog.LevelDebug
}

// rejected logs r, answered with an error status, through the fallback logger,
// which is what the transport can reach.
func (c *serverConn) rejected(r *http.Request, reason string, level slog.Level, err error) {
	args := []any{"transport", "polling", "remote_addr", r.RemoteAddr, "reason", reason}
	if sid := r.URL.Query().Get("sid"); sid != "" {
		args = append(args, "sid", sid)
	}
	if err != nil {
		args = append(args, "err", err)
	}
	logger.Log.Log(context.Background(), level, "engineio: request rejected", args...)
}

// postStatus maps an error of FeedIn to the status of the POST it answers.
func postStatus(err error) int {
	if errors.Is(err, payload.ErrTooLarge) {
		return http.StatusRequestEntityTooLarge
	}
	return http.StatusBadRequest
}

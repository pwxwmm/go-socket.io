package polling

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/utils"
)

// closeTimeout bounds how long CloseSession waits for the POST in flight and for the CLOSE packet.
const closeTimeout = time.Second

// closeBody is the polling body that ends the session: one CLOSE packet.
var closeBody = []byte{packet.CLOSE.StringByte()}

type clientConn struct {
	*payload.Payload

	log          *slog.Logger // of the client; logger.Log until internal.SetLogger
	httpClient   *http.Client
	request      http.Request
	remoteHeader atomic.Value

	// cancel aborts the requests in flight, such as a long poll, once the
	// connection is closed.
	ctx    context.Context
	cancel context.CancelFunc

	opened     atomic.Bool // the request URL carries the sid
	endSession sync.Once
	dropping   sync.Mutex // guards dropped and the close of the payload that goes with it
	dropped    bool       // Close has run: no CLOSE is sent from now on
	// posting is held from the wait for packets to the answer of their POST: the server
	// rejects overlapping POSTs, and CLOSE must follow the packets already accepted. No
	// record is written under it: CloseSession, which a log handler can call, takes it.
	posting sync.Mutex
}

// fail ends the connection after a request failed and returns the failure for logFailed.
// Once the payload is closed it does nothing and returns nil: the reader and writer report why
// it closed, and CloseSession may still be sending.
func (c *clientConn) fail(op string, err error) error {
	if c.Payload.Closed() {
		return nil
	}
	err = c.Payload.Store(op, err)
	_ = c.Close() // always nil
	return err
}

// failPost is fail for a POST of packets. It also ends a CloseSession that waits for that
// POST, which then sends no CLOSE. The caller holds posting.
func (c *clientConn) failPost(err error) error {
	err = c.fail("post", err)
	c.cancel()
	return err
}

// logFailed logs what fail returned.
func (c *clientConn) logFailed(op string, err error) {
	if err != nil {
		c.debug("engineio: "+op+" request failed", err)
	}
}

// debug logs the error of a request, whose text can hold the URL.
func (c *clientConn) debug(msg string, err error) {
	if c.log.Enabled(context.Background(), slog.LevelDebug) {
		c.log.Debug(msg, "err", internal.LogErr(err))
	}
}

// Close closes the payload and aborts the requests in flight. It does not tell the server,
// so that a client can drop this connection and keep the session, as an upgrade does. A
// CloseSession called once the reader or a writer has seen the close sends no CLOSE either.
func (c *clientConn) Close() error {
	c.dropping.Lock()
	c.dropped = true
	err := c.Payload.Close()
	c.dropping.Unlock()
	c.cancel()
	return err
}

// CloseSession closes the connection and the session. It closes the payload, which releases
// the reader and the writers at once, and tells the server with a CLOSE packet, as the Node
// client does; without it a server that has no poll waiting would notice only at its ping
// timeout. The CLOSE follows the packets whose writers have returned. CloseSession waits for
// it up to closeTimeout, then aborts the requests in flight. It sends no CLOSE before the
// OPEN packet, after Close, when a request had failed before it, or when the POST in flight
// fails: with a transport error, a status other than 200 or, for a poll, a wrong content
// type. A poll response that cannot be used is no such failure: see endUnusable.
func (c *clientConn) CloseSession() error {
	var sendErr error
	var rest discarded
	c.endSession.Do(func() {
		c.dropping.Lock()
		dropped := c.dropped
		c.dropping.Unlock()
		if dropped || !c.opened.Load() {
			return
		}
		_ = c.Payload.Close() // always nil
		defer time.AfterFunc(closeTimeout, c.cancel).Stop()

		c.posting.Lock()
		defer c.posting.Unlock()
		if c.ctx.Err() != nil {
			return
		}
		resp, err := c.post(closeBody)
		if err != nil {
			sendErr = err
			return
		}
		rest = discardBody(resp.Body)
	})
	err := c.Close()
	if sendErr != nil {
		c.debug("engineio: send close packet failed", sendErr)
	}
	c.logDiscarded(rest)
	return err
}

func (c *clientConn) Open() (transport.ConnParameters, error) {
	// Payload.FeedIn calls must not overlap. getOpen's FeedIn returns only
	// after the whole open response has been read, which can be after Open
	// returns, so serveGet waits for it before its first poll.
	opened := make(chan struct{})
	go func() {
		defer close(opened)
		c.getOpen()
	}()

	_, pt, r, err := c.NextReader()
	if err != nil {
		return transport.ConnParameters{}, err
	}

	if pt != packet.OPEN {
		if err = r.Close(); err != nil {
			c.log.Warn("engineio: close reader failed", "err", err)
		}

		return transport.ConnParameters{}, errors.New("invalid open")
	}

	conn, err := transport.ReadConnParameters(r)
	if err != nil {
		if closeErr := r.Close(); closeErr != nil {
			c.log.Debug("engineio: read open packet failed", "err", err)
		}

		return transport.ConnParameters{}, err
	}

	if err = r.Close(); err != nil {
		return transport.ConnParameters{}, err
	}

	if conn.MaxPayload > 0 {
		c.Payload.SetWriteLimit(conn.MaxPayload)
	}

	query := c.request.URL.Query()
	query.Set("sid", conn.SID)
	c.request.URL.RawQuery = query.Encode()
	c.opened.Store(true)

	go c.serveGet(opened)
	go c.servePost()

	return conn, nil
}

func (c *clientConn) URL() url.URL {
	return *c.request.URL
}

func (c *clientConn) LocalAddr() net.Addr {
	return Addr{""}
}

func (c *clientConn) RemoteAddr() net.Addr {
	return Addr{c.request.Host}
}

func (c *clientConn) RemoteHeader() http.Header {
	ret := c.remoteHeader.Load()
	if ret == nil {
		return nil
	}
	return ret.(http.Header)
}

func (c *clientConn) Resume() {
	c.Payload.Resume()

	go c.serveGet(nil)
	go c.servePost()
}

func (c *clientConn) servePost() {
	var buf bytes.Buffer
	for {
		rest, failure, ok := c.postNext(&buf)
		c.logDiscarded(rest)
		c.logFailed("post", failure)
		if !ok {
			return
		}
	}
}

// postNext waits for packets and sends them in one POST. It reports false when the
// connection has ended, and returns what servePost logs.
func (c *clientConn) postNext(buf *bytes.Buffer) (rest discarded, failure error, ok bool) {
	c.posting.Lock()
	defer c.posting.Unlock()

	buf.Reset()
	if err := c.Payload.FlushOut(buf); err != nil {
		return rest, nil, false
	}

	resp, err := c.post(buf.Bytes())
	if err != nil {
		return rest, c.failPost(err), false
	}

	rest = discardBody(resp.Body)

	if resp.StatusCode != http.StatusOK {
		return rest, c.failPost(fmt.Errorf("invalid response: %s(%d)", resp.Status, resp.StatusCode)), false
	}

	c.remoteHeader.Store(resp.Header)
	return rest, nil, true
}

// post sends body in one POST of the session. The caller holds posting.
func (c *clientConn) post(body []byte) (*http.Response, error) {
	req := c.request
	reqUrl := *req.URL
	query := reqUrl.Query()
	query.Set("t", utils.Timestamp())
	reqUrl.RawQuery = query.Encode()

	req.URL = &reqUrl
	req.Method = http.MethodPost
	req.Body = io.NopCloser(bytes.NewReader(body))
	req.ContentLength = int64(len(body))

	return c.httpClient.Do(&req)
}

func (c *clientConn) getOpen() {
	req := c.request
	query := req.URL.Query()

	reqUrl := *req.URL
	req.URL = &reqUrl
	req.Method = http.MethodGet

	query.Set("t", utils.Timestamp())
	req.URL.RawQuery = query.Encode()

	resp, err := c.httpClient.Do(&req)
	if err != nil {
		c.logFailed("get", c.fail("get", err))

		return
	}

	defer func() {
		c.logDiscarded(discardBody(resp.Body))
	}()

	if resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("invalid request: %s(%d)", resp.Status, resp.StatusCode)
	}

	if err == nil {
		err = checkContentType(resp.Header.Get("Content-Type"))
		if err != nil {
			c.log.Debug("engineio: unsupported content type", "err", err)
		}
	}

	if err != nil {
		c.logFailed("get", c.fail("get", err))

		return
	}

	c.remoteHeader.Store(resp.Header)

	if err = c.Payload.FeedIn(resp.Body); err != nil {
		c.endUnusable(err)
		c.debug("engineio: get payload failed", err)

		return
	}
}

// endUnusable ends the session when a response with status 200 could not be used: it was over
// the read limit, cut off or malformed. The server knows nothing of that and keeps the session,
// so it is told with CLOSE. Any other FeedIn error is a close, a pause or a passed deadline,
// which the payload reports itself.
func (c *clientConn) endUnusable(err error) {
	switch {
	case errors.Is(err, payload.ErrTooLarge): // the only one that does not close the payload
		if !c.Payload.Closed() {
			err = c.Payload.Store("get", err)
		}
	case !c.Payload.Closed() || err == io.EOF: // io.EOF: Close or CloseSession
		return
	}
	_ = c.CloseSession() // always nil; sends nothing when the connection has been dropped
	c.debug("engineio: get response unusable", err)
}

// serveGet polls until a request fails or the payload is closed or paused. If
// after is not nil, the first poll is sent after it is closed.
func (c *clientConn) serveGet(after <-chan struct{}) {
	if after != nil {
		<-after
	}

	req := c.request
	reqUrl := *req.URL

	req.URL = &reqUrl
	req.Method = http.MethodGet

	query := req.URL.Query()
	for {
		query.Set("t", utils.Timestamp())
		req.URL.RawQuery = query.Encode()

		resp, err := c.httpClient.Do(&req)
		if err != nil {
			c.logFailed("get", c.fail("get", err))

			return
		}

		if resp.StatusCode != http.StatusOK {
			err = fmt.Errorf("invalid request: %s(%d)", resp.Status, resp.StatusCode)
		}

		if err == nil {
			err = checkContentType(resp.Header.Get("Content-Type"))
			if err != nil {
				c.log.Debug("engineio: unsupported content type", "err", err)
			}
		}

		if err != nil {
			c.logDiscarded(discardBody(resp.Body))

			c.logFailed("get", c.fail("get", err))

			return
		}

		if err = c.Payload.FeedIn(resp.Body); err != nil {
			c.endUnusable(err) // before the rest of the body, which can be long
			c.logDiscarded(discardBody(resp.Body))

			return
		}

		c.remoteHeader.Store(resp.Header)
	}
}

// discarded holds the failures of discardBody for logDiscarded.
type discarded struct{ readErr, closeErr error }

// discardBody reads the rest of body and closes it.
func discardBody(body io.ReadCloser) (d discarded) {
	_, d.readErr = io.Copy(io.Discard, body)
	d.closeErr = body.Close()
	return d
}

func (c *clientConn) logDiscarded(d discarded) {
	if d.readErr != nil {
		c.log.Debug("engineio: discard body failed", "err", d.readErr)
	}
	if d.closeErr != nil {
		c.log.Debug("engineio: close body failed", "err", d.closeErr)
	}
}

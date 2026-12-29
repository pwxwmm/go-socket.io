package polling

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/utils"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// closeTimeout bounds how long CloseSession waits for the POST in flight and for the CLOSE packet.
const closeTimeout = time.Second

// closeBody is the polling body that ends the session: one CLOSE packet.
var closeBody = []byte{packet.CLOSE.StringByte()}

type clientConn struct {
	*payload.Payload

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
	// rejects overlapping POSTs, and CLOSE must follow the packets already accepted.
	posting sync.Mutex
}

// fail ends the connection after a request failed. Once the payload is closed it does
// nothing: the reader and writer report why it closed, and CloseSession may still be sending.
func (c *clientConn) fail(op string, err error) {
	if c.Payload.Closed() {
		return
	}
	err = c.Payload.Store(op, err)
	logger.Log.Debug("engineio: "+op+" request failed", "err", err)
	_ = c.Close() // always nil
}

// failPost is fail for a POST of packets. It also ends a CloseSession that waits for that
// POST, which then sends no CLOSE. The caller holds posting.
func (c *clientConn) failPost(err error) {
	c.fail("post", err)
	c.cancel()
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
			logger.Log.Debug("engineio: send close packet failed", "err", err)
			return
		}
		discardBody(resp.Body)
	})
	return c.Close()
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
			logger.Log.Warn("engineio: close reader failed", "err", err)
		}

		return transport.ConnParameters{}, errors.New("invalid open")
	}

	conn, err := transport.ReadConnParameters(r)
	if err != nil {
		if closeErr := r.Close(); closeErr != nil {
			logger.Log.Debug("engineio: read open packet failed", "err", err)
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
	for c.postNext(&buf) {
	}
}

// postNext waits for packets and sends them in one POST. It reports false when the
// connection has ended.
func (c *clientConn) postNext(buf *bytes.Buffer) bool {
	c.posting.Lock()
	defer c.posting.Unlock()

	buf.Reset()
	if err := c.Payload.FlushOut(buf); err != nil {
		return false
	}

	resp, err := c.post(buf.Bytes())
	if err != nil {
		c.failPost(err)
		return false
	}

	discardBody(resp.Body)

	if resp.StatusCode != http.StatusOK {
		c.failPost(fmt.Errorf("invalid response: %s(%d)", resp.Status, resp.StatusCode))
		return false
	}

	c.remoteHeader.Store(resp.Header)
	return true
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
		c.fail("get", err)

		return
	}

	defer func() {
		discardBody(resp.Body)
	}()

	if resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("invalid request: %s(%d)", resp.Status, resp.StatusCode)
	}

	if err == nil {
		err = checkContentType(resp.Header.Get("Content-Type"))
		if err != nil {
			logger.Log.Debug("engineio: unsupported content type", "err", err)
		}
	}

	if err != nil {
		c.fail("get", err)

		return
	}

	c.remoteHeader.Store(resp.Header)

	if err = c.Payload.FeedIn(resp.Body); err != nil {
		logger.Log.Debug("engineio: get payload failed", "err", err)
		c.endUnusable(err)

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
	logger.Log.Debug("engineio: get response unusable", "err", err)
	_ = c.CloseSession() // always nil; sends nothing when the connection has been dropped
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
			c.fail("get", err)

			return
		}

		if resp.StatusCode != http.StatusOK {
			err = fmt.Errorf("invalid request: %s(%d)", resp.Status, resp.StatusCode)
		}

		if err == nil {
			err = checkContentType(resp.Header.Get("Content-Type"))
			if err != nil {
				logger.Log.Debug("engineio: unsupported content type", "err", err)
			}
		}

		if err != nil {
			discardBody(resp.Body)

			c.fail("get", err)

			return
		}

		if err = c.Payload.FeedIn(resp.Body); err != nil {
			c.endUnusable(err) // before the rest of the body, which can be long
			discardBody(resp.Body)

			return
		}

		c.remoteHeader.Store(resp.Header)
	}
}

func discardBody(body io.ReadCloser) {
	_, err := io.Copy(io.Discard, body)
	if err != nil {
		logger.Log.Debug("engineio: discard body failed", "err", err)
	}

	if err = body.Close(); err != nil {
		logger.Log.Debug("engineio: close body failed", "err", err)
	}
}

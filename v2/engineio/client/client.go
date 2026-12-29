package client

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// Opener is client connection which need receive open message first.
type Opener interface {
	Open() (transport.ConnParameters, error)
}

// SessionCloser is an optional interface of the transport.Conn of a client, for a transport
// on which closing the connection does not tell the server that the session ends, as on
// polling. Close of the client then calls CloseSession instead of Close of the connection.
type SessionCloser interface {
	// CloseSession tells the server that the session ends and closes the connection. It
	// returns nil when the server could not be told: the session has ended for this side.
	//
	// An implementation must allow several calls, also concurrent ones and together with
	// Close, and tell the server at most once. It must make NextReader and the writers
	// return at once, although it can itself wait for the server, and it must return within
	// a bound of its own: the client sets none, and an application waits for it in Close.
	// Once Close has been called it sends nothing.
	CloseSession() error
}

type client struct {
	conn      transport.Conn
	params    transport.ConnParameters
	transport string
	context   interface{}
	closeOnce sync.Once

	// pingTimer closes the client when no PING arrives within pingInterval +
	// pingTimeout, as the Node client does; each PING restarts it.
	mu        sync.Mutex // guards pingTimer, closed and timedOut
	pingTimer *time.Timer
	closed    bool
	timedOut  bool // pingTimer closed the client
}

// startHeartbeat starts the ping timeout once the OPEN packet is read.
func (c *client) startHeartbeat() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pingTimer = time.AfterFunc(c.params.PingInterval+c.params.PingTimeout, c.pingTimedOut)
}

func (c *client) pingTimedOut() {
	c.mu.Lock()
	c.timedOut = !c.closed
	c.mu.Unlock()
	if err := c.Close(); err != nil {
		logger.Log.Debug("engineio: close connection failed", "err", err)
	}
}

// restartHeartbeat restarts the ping timeout after a PING, unless the client is closed.
func (c *client) restartHeartbeat() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed && c.pingTimer != nil {
		c.pingTimer.Reset(c.params.PingInterval + c.params.PingTimeout)
	}
}

// readErr returns err, the failure of a read, marked as a ping timeout when the
// missing PING closed the client.
func (c *client) readErr(err error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.timedOut {
		return fmt.Errorf("ping timeout: %w", err)
	}
	return err
}

func (c *client) SetContext(v interface{}) {
	c.context = v
}

func (c *client) Context() interface{} {
	return c.context
}

func (c *client) ID() string {
	return c.params.SID
}

func (c *client) Transport() string {
	return c.transport
}

// Close ends the session and closes the connection. On polling it waits for the packets
// already written and for the CLOSE packet to reach the server, at most one second; NextReader
// and the writers do not wait with it.
func (c *client) Close() error {
	c.stop()
	if sc, ok := c.conn.(SessionCloser); ok {
		return sc.CloseSession()
	}
	return c.conn.Close()
}

// closeFromReader is Close for the reader, which must not wait for CLOSE to reach the server.
// It cannot leave out CLOSE either: the reader can be the first to learn that the session ends.
func (c *client) closeFromReader() {
	c.stop()
	closeConn := func() {
		if err := c.Close(); err != nil {
			logger.Log.Debug("engineio: close connection failed", "err", err)
		}
	}
	if _, ok := c.conn.(SessionCloser); ok {
		go closeConn() // ends within the bound of Close
		return
	}
	closeConn()
}

// stop ends the heartbeat.
func (c *client) stop() {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		if c.pingTimer != nil {
			c.pingTimer.Stop()
		}
		c.mu.Unlock()
	})
}

// NextReader returns the next MESSAGE and answers each PING read before it with PONG;
// it is the client's only reader. A caller that does not call it for longer than
// pingInterval + pingTimeout, or holds a reader open that long, misses PINGs: the
// client then closes, as on a silent server, and NextReader fails with "ping timeout".
func (c *client) NextReader() (frame.Type, io.ReadCloser, error) {
	for {
		ft, pt, r, err := c.conn.NextReader()
		if err != nil {
			return 0, nil, c.readErr(err)
		}

		switch pt {
		case packet.PING:
			// Answer with PONG, as the Node client does. A failure closes the client, as
			// engine.io-client closes on a transport error, and reaches the reader.
			if err = r.Close(); err != nil {
				logger.Log.Debug("engineio: close reader failed", "err", err)
			}
			c.restartHeartbeat()
			w, err := c.conn.NextWriter(frame.String, packet.PONG)
			if err == nil {
				err = w.Close()
			}
			if err != nil {
				c.closeFromReader()
				return 0, nil, c.readErr(err)
			}
			continue

		case packet.CLOSE:
			// The server has ended the session: it is not told.
			c.stop()
			if err = c.conn.Close(); err != nil {
				logger.Log.Debug("engineio: close connection failed", "err", err)
			}

			return 0, nil, io.EOF

		case packet.MESSAGE:
			return ft, r, nil
		}

		// Transports keep a read failure, so the next NextReader returns it: DEBUG.
		if err = r.Close(); err != nil {
			logger.Log.Debug("engineio: close reader failed", "err", err)
		}
	}
}

func (c *client) NextWriter(typ frame.Type) (io.WriteCloser, error) {
	return c.conn.NextWriter(typ, packet.MESSAGE)
}

func (c *client) URL() url.URL {
	return c.conn.URL()
}

func (c *client) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}

func (c *client) RemoteAddr() net.Addr {
	return c.conn.RemoteAddr()
}

func (c *client) RemoteHeader() http.Header {
	return c.conn.RemoteHeader()
}

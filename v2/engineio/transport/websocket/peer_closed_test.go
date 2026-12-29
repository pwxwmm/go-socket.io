package websocket

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"syscall"
	"testing"

	"github.com/gobwas/ws"
	"github.com/stretchr/testify/require"
)

// failingConn reads src and fails every write with writeErr, when set.
type failingConn struct {
	sourceConn
	writeErr error
	onClose  func()
}

func (c failingConn) Close() error {
	if c.onClose != nil {
		c.onClose()
	}
	return nil
}

func (c failingConn) Write(p []byte) (int, error) {
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	return len(p), nil
}

// readerFunc is a function that reads.
type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// startedConn reports on started that its first Read has started.
type startedConn struct {
	net.Conn
	started chan struct{}
}

func (c startedConn) Read(p []byte) (int, error) {
	select {
	case c.started <- struct{}{}:
	default:
	}
	return c.Conn.Read(p)
}

// TestPeerClosed: a valid close frame, also one whose answer fails, and a read that fails on
// the network mark the connection as ended by its peer. The mark is set before the connection
// is closed, because a writer that this close interrupts looks at it. A failed pong, a
// violation, a passed read deadline and a close by this side do not set it, the last also when
// a close frame of the peer is read afterwards.
func TestPeerClosed(t *testing.T) {
	valid := ws.NewCloseFrame(ws.NewCloseFrameBody(ws.StatusNormalClosure, "bye"))
	invalid := ws.NewCloseFrame(ws.NewCloseFrameBody(ws.StatusNoStatusRcvd, ""))
	broken := errors.New("broken pipe")
	reset := &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", syscall.ECONNRESET)}
	lost := &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", syscall.ETIMEDOUT)}
	for _, tc := range []struct {
		name     string
		in       []byte
		then     error // of the read after in
		writeErr error
		want     bool
	}{
		{"close frame", peerFrames(true, valid), io.EOF, nil, true},
		{"close frame, answer fails", peerFrames(true, valid), io.EOF, broken, true},
		{"empty close frame, answer fails", peerFrames(true, ws.NewCloseFrame(nil)), io.EOF, broken, true},
		{"close frame with an invalid status", peerFrames(true, invalid), io.EOF, nil, false},
		{"close frame with a payload of one byte", peerFrames(true, ws.NewCloseFrame([]byte{3})), io.EOF, nil, false},
		{"close frame with an invalid status, answer fails", peerFrames(true, invalid), io.EOF, broken, false},
		{"ping, pong fails", peerFrames(true, ws.NewPingFrame([]byte("p"))), io.EOF, broken, false},
		{"EOF", nil, io.EOF, nil, true},
		{"EOF inside a ping", peerFrames(true, ws.NewPingFrame([]byte("ping")))[:8], io.EOF, nil, true},
		{"reset", nil, reset, nil, true},
		{"TCP timeout", nil, lost, nil, true},
		{"read deadline", nil, &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}, nil, false},
		{"frame without a mask", peerFrames(false, valid), io.EOF, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := io.MultiReader(bytes.NewReader(tc.in), readerFunc(func([]byte) (int, error) { return 0, tc.then }))
			var c *conn
			closed, atClose := false, false // atClose: PeerClosed when the connection was closed
			onClose := func() { closed, atClose = true, c.PeerClosed() }
			mc, err := newMessageConn(failingConn{sourceConn{src: src}, tc.writeErr, onClose}, nil, false, 64, 0)
			require.NoError(t, err)
			c = &conn{mc: mc, maxBytes: 64}
			require.False(t, c.PeerClosed())
			_, _, _, err = c.NextReader()
			require.Error(t, err)
			require.Equal(t, tc.want, c.PeerClosed(), "after %v", err)
			require.True(t, closed)
			require.Equal(t, tc.want, atClose, "when the connection was closed")
		})
	}
	t.Run("close frame after a close by this side", func(t *testing.T) {
		var mc *messageConn
		frames := bytes.NewReader(peerFrames(true, valid))
		src := readerFunc(func(p []byte) (int, error) { // the reader waits while a failed writer closes
			_ = mc.Close()
			return frames.Read(p)
		})
		mc, err := newMessageConn(failingConn{sourceConn: sourceConn{src: src}}, nil, false, 64, 0)
		require.NoError(t, err)
		_, _, err = mc.readMessage()
		require.Error(t, err)
		require.Zero(t, frames.Len(), "the close frame was read")
		require.False(t, mc.peerClosed.Load())
	})
	t.Run("close by this side", func(t *testing.T) {
		server, _ := tcpPair(t)
		conn := startedConn{server, make(chan struct{}, 1)}
		mc, err := newMessageConn(conn, nil, false, 64, 0)
		require.NoError(t, err)
		read := make(chan error, 1)
		go func() { _, _, err := mc.readMessage(); read <- err }()
		<-conn.started
		require.NoError(t, mc.Close())
		require.Error(t, <-read)
		require.False(t, mc.peerClosed.Load())
	})
}

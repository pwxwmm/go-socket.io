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
}

func (c failingConn) Write(p []byte) (int, error) {
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	return len(p), nil
}

// failingReader fails every read with err.
type failingReader struct{ err error }

func (r failingReader) Read([]byte) (int, error) { return 0, r.err }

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
// the network mark the connection as ended by its peer. A failed pong, a violation, a passed
// read deadline and a close by this side do not.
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
			src := io.MultiReader(bytes.NewReader(tc.in), failingReader{tc.then})
			mc, err := newMessageConn(failingConn{sourceConn{src: src}, tc.writeErr}, nil, false, 64, 0)
			require.NoError(t, err)
			c := &conn{mc: mc, maxBytes: 64}
			require.False(t, c.PeerClosed())
			_, _, _, err = c.NextReader()
			require.Error(t, err)
			require.Equal(t, tc.want, c.PeerClosed(), "after %v", err)
		})
	}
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

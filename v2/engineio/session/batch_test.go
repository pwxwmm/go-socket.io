package session

import (
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
)

// batchPeer is a peerConn that takes batches: it takes the messages, unless early is set, and
// reports the first written of them as written; before runs first.
type batchPeer struct {
	*peerConn
	early   bool
	written int
	err     error
	before  func()
}

func (c *batchPeer) WriteBatch(take func() []payload.Packet) (int, error) {
	c.before()
	if !c.early {
		take()
	}
	return c.written, c.err
}

type pausedError struct{ error }

func (pausedError) Temporary() bool { return true }

// TestSessionWriteBatchUpgrade: when an upgrade replaces the connection before a batch, or in
// the middle of one, the new connection gets the messages that were not written, once and in
// order, and the caller sees no error.
func TestSessionWriteBatchUpgrade(t *testing.T) {
	batch := []payload.Packet{
		{Frame: frame.String, Type: packet.MESSAGE, Data: []byte("a")},
		{Frame: frame.String, Type: packet.MESSAGE, Data: []byte("b")},
		{Frame: frame.Binary, Type: packet.MESSAGE, Data: []byte("c")},
	}
	for name, err := range map[string]error{"paused": pausedError{errors.New("paused")}, "closed": io.EOF} {
		t.Run(name, func(t *testing.T) {
			next := newPeerConn()
			var s *Session
			old := &batchPeer{newPeerConn(), false, 1, err, func() { s.switchTransport("websocket", next) }}
			s = newTestSession(t, old, "polling")
			takes := 0
			take := func() []payload.Packet { takes++; return batch }
			n, err := s.WriteBatch(take)
			require.NoError(t, err)
			require.Equal(t, 3, n)
			require.Equal(t, 1, takes)
			for _, p := range batch[1:] {
				require.Equal(t, writtenPacket{ft: p.Frame, pt: p.Type, data: string(p.Data)}, next.receive(t))
			}

			// From now on each message is sent on its own, by the caller.
			n, err = s.WriteBatch(take)
			require.Equal(t, errors.ErrUnsupported, err)
			require.Zero(t, n)
			require.Equal(t, 1, takes)

			// A batch that waited for a poll until the upgrade is not taken either.
			old.early, old.written = true, 0
			s = newTestSession(t, old, "polling")
			_, err = s.WriteBatch(take)
			require.Equal(t, errors.ErrUnsupported, err)
			require.Equal(t, 1, takes)
			require.Empty(t, next.out)
		})
	}

	t.Run("new connection fails", func(t *testing.T) {
		next := newPeerConn()
		next.failWrites.Store(true)
		var s *Session
		old := &batchPeer{newPeerConn(), false, 1, io.EOF, func() { s.switchTransport("websocket", next) }}
		s = newTestSession(t, old, "polling")
		n, err := s.WriteBatch(func() []payload.Packet { return batch })
		require.Equal(t, 1, n)
		require.Equal(t, errWriteFailed, err)
		require.Equal(t, reasonTransportError, s.cause.Load().reason)
	})
}

// TestSessionWriteBatchFails: a failed batch gives the caller the error and the number of
// messages written, and the session the close reason of a failed write.
func TestSessionWriteBatchFails(t *testing.T) {
	old := &batchPeer{newPeerConn(), false, 2, errWriteFailed, func() {}}
	s := newTestSession(t, old, "polling")
	n, err := s.WriteBatch(func() []payload.Packet { return make([]payload.Packet, 3) })
	require.Equal(t, 2, n)
	require.Equal(t, errWriteFailed, err)
	require.Equal(t, reasonTransportError, s.cause.Load().reason)
}

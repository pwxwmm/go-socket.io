// Package splitwrite makes a large write to a peer that does not read block on every
// platform, for the tests of engineio. It imports no package of this repository, so
// in-package tests can use it.
package splitwrite

import "net"

// partSize is the most a connection of Listener passes to one Write of the socket.
const partSize = 64 << 10

// Listener returns ln with connections that write their data in parts of at most 64 KiB.
//
// Windows accepts a write of any size while the send queue of the socket is below its
// limit: a single 16 MiB write to a peer that does not read succeeds at once, and no
// write deadline can expire. In parts, the queue fills after the first ones and the next
// blocks, as the rest of a single write does on Linux and macOS. The deadlines of the
// connection apply to every part.
func Listener(ln net.Listener) net.Listener { return listener{ln} }

type listener struct{ net.Listener }

func (l listener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return conn{c}, nil
}

// conn embeds the interface, so that ReadFrom of a *net.TCPConn does not bypass Write.
type conn struct{ net.Conn }

func (c conn) Write(b []byte) (n int, err error) {
	for {
		part := b[n:min(len(b), n+partSize)]
		m, err := c.Conn.Write(part)
		n += m
		if err != nil || n == len(b) {
			return n, err
		}
	}
}

// CloseWrite lets a websocket connection half-close after its close frame, as on TCP.
func (c conn) CloseWrite() error {
	return c.Conn.(interface{ CloseWrite() error }).CloseWrite()
}

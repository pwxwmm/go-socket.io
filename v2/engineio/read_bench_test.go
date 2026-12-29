package engineio_test

import (
	"context"
	"net"
	"net/http"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/gobwas/ws"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// pipeListener accepts the server ends of in-memory connections, so that thousands of
// sessions take no ports.
type pipeListener chan net.Conn

func (l pipeListener) Accept() (net.Conn, error) {
	if c, ok := <-l; ok {
		return c, nil
	}
	return nil, net.ErrClosed
}

func (l pipeListener) Close() error   { return nil }
func (l pipeListener) Addr() net.Addr { return &net.TCPAddr{} }

// BenchmarkWebsocketRead compares the websocket transport that a server without
// Options.Transports has, with its read buffer of 4 KiB, with one that reads unbuffered.
//
// message: one operation is a text message of 32 bytes that a client writes to a loopback TCP
// connection and the session then reads, so a message never waits in the buffer behind
// another one.
//
// idle-session: B/op is the heap that one idle session holds, both ends of its in-memory
// connection included, after a garbage collection. One operation opens 500 sessions, measures
// them, closes them and waits until the runtime has dropped their stopped ping timers, which
// hold them; ns/op and allocs/op are those of the whole operation and say nothing about reads.
func BenchmarkWebsocketRead(b *testing.B) {
	configs := []struct {
		name       string
		transports []transport.Transport
	}{
		{"default", nil},
		{"unbuffered", []transport.Transport{polling.Default, &websocket.Transport{}}},
	}
	var clients sync.WaitGroup // the readers of the client ends
	open := func(b *testing.B, srv *engineio.Server, addr string, dial func(context.Context, string, string) (net.Conn, error)) (net.Conn, engineio.Conn) {
		client, _, _, err := ws.Dialer{NetDial: dial}.Dial(context.Background(), "ws://"+addr+"/?EIO=4&transport=websocket")
		if err != nil {
			b.Fatal(err)
		}
		clients.Go(func() { // reads OPEN, without which its write blocks on a pipe
			for buf := make([]byte, 64); err == nil; {
				_, err = client.Read(buf)
			}
		})
		conn, acceptErr := srv.Accept()
		if acceptErr != nil {
			b.Fatal(acceptErr)
		}
		return client, conn
	}
	for _, bc := range configs {
		b.Run("message/"+bc.name, func(b *testing.B) {
			srv := engineio.NewServer(&engineio.Options{Transports: bc.transports})
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = ln.Close() }()
			go func() { _ = http.Serve(ln, srv) }()
			client, conn := open(b, srv, ln.Addr().String(), nil)
			defer func() { _, _ = client.Close(), conn.Close() }()
			message := ws.MustCompileFrame(ws.MaskFrame(ws.NewTextFrame([]byte("4abcdefghijklmnopqrstuvwxyz012345"))))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := client.Write(message); err != nil {
					b.Fatal(err)
				}
				_, r, err := conn.NextReader()
				if err != nil {
					b.Fatal(err)
				}
				_ = r.Close()
			}
		})
	}
	heap := func() float64 {
		var m runtime.MemStats
		runtime.GC()
		runtime.GC() // empties the pools
		runtime.ReadMemStats(&m)
		return float64(m.HeapAlloc)
	}
	for _, bc := range configs {
		b.Run("idle-session/"+bc.name, func(b *testing.B) {
			const interval = 200 * time.Millisecond // of the ping, longer than sessions stay open
			srv := engineio.NewServer(&engineio.Options{Transports: bc.transports, PingInterval: interval})
			ln := make(pipeListener)
			defer close(ln)
			go func() { _ = http.Serve(ln, srv) }()
			dial := func(context.Context, string, string) (net.Conn, error) {
				client, server := net.Pipe()
				ln <- server
				return client, nil
			}
			conns := make([]engineio.Conn, 500)
			var held float64
			for b.Loop() {
				before := heap()
				for i := range conns {
					_, conns[i] = open(b, srv, "pipe", dial)
				}
				held += heap() - before
				for i, conn := range conns {
					_ = conn.Close()
					srv.Remove(conn.ID())
					conns[i] = nil
				}
				clients.Wait()
				time.Sleep(interval + interval/4)
			}
			b.ReportMetric(held/float64(b.N*len(conns)), "B/op")
		})
	}
}

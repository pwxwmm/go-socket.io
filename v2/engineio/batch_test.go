package engineio_test

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/engineio/session"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// numbered returns the message with the number i, every third one binary.
func numbered(i int) payload.Packet {
	if i%3 == 2 {
		return payload.Packet{Frame: frame.Binary, Type: packet.MESSAGE, Data: binary.BigEndian.AppendUint32(nil, uint32(i))}
	}
	return payload.Packet{Frame: frame.String, Type: packet.MESSAGE, Data: strconv.AppendInt(nil, int64(i), 10)}
}

// readNumbers sends the numbers of the messages of c to out until c ends.
func readNumbers(c transport.Conn, out chan<- int) {
	defer close(out)
	for {
		ft, pt, r, err := c.NextReader()
		if err != nil {
			return
		}
		b, err := io.ReadAll(r)
		if cerr := r.Close(); err != nil || cerr != nil {
			return
		}
		if pt != packet.MESSAGE {
			continue
		}
		n := -1
		if ft == frame.Binary && len(b) == 4 {
			n = int(binary.BigEndian.Uint32(b))
		} else if ft == frame.String {
			n, _ = strconv.Atoi(string(b))
		}
		out <- n
	}
}

// writeNumbers writes messages until stop is closed, then a last batch, and returns how many
// it wrote. size gives the length of the next batch.
func writeNumbers(conn engineio.Conn, stop <-chan struct{}, size func() int) (next int, err error) {
	take := func() []payload.Packet {
		packets := make([]payload.Packet, size())
		for i := range packets {
			packets[i] = numbered(next + i)
		}
		return packets
	}
	for last := false; ; {
		n, err := conn.(engineio.BatchWriter).WriteBatch(take)
		next += n
		if err == errors.ErrUnsupported {
			for _, p := range take() {
				w, err := conn.NextWriter(p.Frame)
				if err != nil {
					return next, err
				}
				_, err = w.Write(p.Data)
				if err = errors.Join(err, w.Close()); err != nil {
					return next, err
				}
				next++
			}
		} else if err != nil {
			return next, err
		}
		if last {
			return next, nil
		}
		select {
		case <-stop:
			last = true
		default:
		}
	}
}

// upgradeUnderBatches opens a polling session, writes batches to it without a break while the
// client upgrades to websocket, and requires that the client receives every message once and
// in order: first those on polling, then those on websocket. It returns both numbers.
func upgradeUnderBatches(t *testing.T, size func() int, beforeProbe, beforeUpgrade, after time.Duration) (onPolling, onWebsocket int) {
	f := newGuardFixture(t, &engineio.Options{})
	p := dialRaw(t, polling.Default, f.url)
	conn := f.accept(t)
	go func() { _ = readAll(conn) }()
	pollings, websockets := make(chan int, 1<<20), make(chan int, 1<<20)
	require.NoError(t, p.SetReadDeadline(time.Now().Add(20*time.Second)))
	go readNumbers(p, pollings)

	type result struct {
		n   int
		err error
	}
	stop, written := make(chan struct{}), make(chan result, 1)
	go func() {
		n, err := writeNumbers(conn, stop, size)
		written <- result{n, err}
	}()

	time.Sleep(beforeProbe)
	u, err := url.Parse(f.url + "/?EIO=4&sid=" + conn.ID())
	require.NoError(t, err)
	ws, err := websocket.Default.Dial(u, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ws.Close() })
	writePacket(t, ws, packet.PING, "probe")
	pt, _ := readPacket(t, ws)
	require.Equal(t, packet.PONG, pt)
	require.NoError(t, ws.SetReadDeadline(time.Now().Add(20*time.Second)))
	go readNumbers(ws, websockets)
	time.Sleep(beforeUpgrade)
	writePacket(t, ws, packet.UPGRADE, "")
	require.Eventually(t, func() bool { return conn.(*session.Session).Transport() == "websocket" },
		5*time.Second, time.Millisecond)
	time.Sleep(after)
	close(stop)
	var res result
	select {
	case res = <-written:
	case <-time.After(10 * time.Second):
		t.Fatal("the writer is blocked")
	}
	require.NoError(t, res.err)
	require.NoError(t, conn.Close())

	next := 0
	for n := range pollings { // ends with the first poll after the switch, which is refused
		require.Equal(t, next, n, "on polling")
		next++
	}
	onPolling = next
	for n := range websockets {
		require.Equal(t, next, n, "on websocket, after %d messages on polling", onPolling)
		next++
	}
	require.Equal(t, res.n, next, "messages lost at the end")
	t.Logf("%d messages on polling, %d on websocket", onPolling, next-onPolling)
	return onPolling, next - onPolling
}

// TestUpgradeUnderBatches: an upgrade in the middle of continuous batches loses, repeats and
// reorders nothing, and both transports carry messages.
func TestUpgradeUnderBatches(t *testing.T) {
	onPolling, onWebsocket := upgradeUnderBatches(t, func() int { return 10 }, 20*time.Millisecond, 20*time.Millisecond, 5*time.Millisecond)
	require.Positive(t, onPolling)
	require.Positive(t, onWebsocket)
}

// TestUpgradeUnderBatchesRandom repeats it with batches of random length, empty ones
// included, and the steps of the upgrade at random moments.
func TestUpgradeUnderBatchesRandom(t *testing.T) {
	for range 15 {
		seed := rand.Uint64()
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rnd, sizes := rand.New(rand.NewPCG(seed, 0)), rand.New(rand.NewPCG(seed, 1))
			wait := func(ms int) time.Duration { return time.Duration(rnd.IntN(ms*1000)) * time.Microsecond }
			upgradeUnderBatches(t, func() int { return sizes.IntN(40) }, wait(5), wait(20), wait(5))
		})
	}
}

// BenchmarkPollingMessages sends 100 messages of 32 bytes to a polling client over HTTP: from
// one goroutine that writes them with NextWriter, one after another, and with one WriteBatch.
// With SOCKETIO_BENCH_METRICS=1 it also reports the messages of one poll.
func BenchmarkPollingMessages(b *testing.B) {
	const count = 100
	message := payload.Packet{Frame: frame.String, Type: packet.MESSAGE, Data: []byte(strings.Repeat("m", 32))}
	batch := make([]payload.Packet, count)
	for i := range batch {
		batch[i] = message
	}
	for _, bc := range []struct {
		name  string
		write func(engineio.Conn) error
	}{
		{"writer", func(conn engineio.Conn) error {
			for range count {
				w, err := conn.NextWriter(message.Frame)
				if err != nil {
					return err
				}
				_, err = w.Write(message.Data)
				if err = errors.Join(err, w.Close()); err != nil {
					return err
				}
			}
			return nil
		}},
		{"batch", func(conn engineio.Conn) error {
			_, err := conn.(engineio.BatchWriter).WriteBatch(func() []payload.Packet { return batch })
			return err
		}},
	} {
		b.Run(bc.name, func(b *testing.B) {
			srv := engineio.NewServer(nil)
			defer func() { _ = srv.Close() }()
			ts := httptest.NewServer(srv)
			defer ts.Close()
			poll := func(query string) string {
				resp, err := http.Get(ts.URL + "/?EIO=4&transport=polling" + query)
				if err != nil {
					b.Fatal(err)
				}
				body, err := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if err != nil || resp.StatusCode != http.StatusOK {
					b.Fatal(resp.Status, err)
				}
				return string(body)
			}
			poll("")
			conn, err := srv.Accept()
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			b.ReportAllocs()
			polls, sent := 0, 0
			for b.Loop() {
				written := make(chan error, 1)
				go func() { written <- bc.write(conn) }()
				for got := 0; got < count; polls++ {
					got += strings.Count(poll("&sid="+conn.ID()), "4"+string(message.Data))
				}
				if err := <-written; err != nil {
					b.Fatal(err)
				}
				sent += count
			}
			if os.Getenv("SOCKETIO_BENCH_METRICS") == "1" {
				b.ReportMetric(float64(sent)/float64(polls), "msgs/poll")
			}
		})
	}
}

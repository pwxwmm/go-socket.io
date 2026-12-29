package polling

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
)

func batchOf(n int) (packets []payload.Packet, body string) {
	records := make([]string, n)
	for i := range n {
		p := payload.Packet{Frame: frame.String, Type: packet.MESSAGE, Data: []byte(fmt.Sprint(i))}
		records[i] = "4" + string(p.Data)
		if i%4 == 3 {
			p.Frame, p.Data, records[i] = frame.Binary, []byte("xyz"), "beHl6"
		}
		packets = append(packets, p)
	}
	return packets, strings.Join(records, "\x1e")
}

// TestServerBatchOneResponse: a waiting poll is answered with all the messages handed over at
// once, text and binary, in one response and in order.
func TestServerBatchOneResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := handshakeConn()
		w := httptest.NewRecorder()
		polled := make(chan struct{})
		go func() { conn.ServeHTTP(w, pollRequest(http.MethodGet)); close(polled) }()
		synctest.Wait() // the poll waits
		packets, body := batchOf(100)
		n, err := conn.WriteBatch(func() []payload.Packet { return packets })
		require.NoError(t, err)
		require.Equal(t, 100, n)
		<-polled
		require.Equal(t, http.StatusOK, w.Code)
		require.Equal(t, body, w.Body.String())
	})
}

// brokenResponse fails every write, as the response of a peer that has gone.
type brokenResponse struct{ *httptest.ResponseRecorder }

func (brokenResponse) Write([]byte) (int, error) { return 0, errors.New("broken pipe") }

// TestServerBatchErrors: every failure gives a batch the error it gives a single writer, both
// while they wait for a poll and once a poll has accepted them. The test runs in a synctest
// bubble, which fails when a goroutine of the connection is left blocked.
func TestServerBatchErrors(t *testing.T) {
	// A writer writes "a" and calls accepted between the hand-over of the poll and the packet.
	writers := map[string]func(*serverConn, func()) error{
		"single": func(conn *serverConn, accepted func()) error {
			w, err := conn.NextWriter(frame.String, packet.MESSAGE)
			if err != nil {
				return err
			}
			accepted()
			_, _ = w.Write([]byte("a"))
			return w.Close()
		},
		"batch": func(conn *serverConn, accepted func()) error {
			n, err := conn.WriteBatch(func() []payload.Packet {
				accepted()
				packets, _ := batchOf(3)
				return packets
			})
			if n != 0 {
				return fmt.Errorf("%d messages written, %w", n, err)
			}
			return err
		},
	}
	for _, tc := range []struct {
		name, want string
		broken     bool // the response of the poll fails
		waits      bool // no poll arrives
		fail       func(conn *serverConn, cancel func())
	}{
		{"failed write", "write: broken pipe", true, false, func(*serverConn, func()) {}},
		{"cancelled poll", "write: poll connection closed prematurely", false, false,
			func(_ *serverConn, cancel func()) { cancel() }},
		{"overlapping poll", "write: overlap from client", false, false, func(conn *serverConn, _ func()) {
			conn.ServeHTTP(httptest.NewRecorder(), pollRequest(http.MethodGet))
		}},
		{"deadline", "write: timeout", false, false, func(conn *serverConn, _ func()) {
			_ = conn.SetWriteDeadline(time.Now().Add(-time.Second))
		}},
		{"deadline without a poll", "write: timeout", false, true, func(*serverConn, func()) {
			time.Sleep(2 * time.Minute)
		}},
		{"close", "EOF", false, false, func(conn *serverConn, _ func()) { _ = conn.Close() }},
		{"close without a poll", "EOF", false, true, func(conn *serverConn, _ func()) { _ = conn.Close() }},
	} {
		for name, write := range writers {
			t.Run(tc.name+"/"+name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					conn := handshakeConn()
					require.NoError(t, conn.SetWriteDeadline(time.Now().Add(time.Minute)))
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					accepted, release := make(chan struct{}), make(chan struct{})
					written := make(chan error, 1)
					go func() { written <- write(conn, func() { close(accepted); <-release }) }()
					polled := make(chan struct{})
					if tc.waits {
						close(polled)
					} else {
						var w http.ResponseWriter = httptest.NewRecorder()
						if tc.broken {
							w = brokenResponse{httptest.NewRecorder()}
						}
						go func() { conn.ServeHTTP(w, pollRequest(http.MethodGet).WithContext(ctx)); close(polled) }()
						<-accepted
					}
					synctest.Wait()
					tc.fail(conn, cancel)
					synctest.Wait()
					close(release)
					require.EqualError(t, <-written, tc.want)
					<-polled
				})
			})
		}
	}
}

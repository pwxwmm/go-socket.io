package client

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// TestClientCloseEndsSession: the server reads the message written just before Close and
// then the end of the session, long before its ping timeout.
func TestClientCloseEndsSession(t *testing.T) {
	for _, tr := range []transport.Transport{&polling.Transport{}, &websocket.Transport{}} {
		t.Run(tr.Name(), func(t *testing.T) {
			srv := engineio.NewServer(nil)
			defer func() { _ = srv.Close() }()
			ts := httptest.NewServer(srv)
			defer ts.Close()
			for range 20 {
				cl, err := (&Dialer{Transports: []transport.Transport{tr}}).Dial(ts.URL, nil)
				require.NoError(t, err)
				conn, err := srv.Accept()
				require.NoError(t, err)
				got := make(chan string, 1)
				ended := make(chan error, 1)
				go func() {
					_, r, err := conn.NextReader()
					if err != nil {
						got <- err.Error()
						return
					}
					b, _ := io.ReadAll(r)
					_ = r.Close()
					got <- string(b)
					_, _, err = conn.NextReader()
					ended <- err
				}()
				w, err := cl.NextWriter(frame.String)
				require.NoError(t, err)
				_, _ = io.WriteString(w, "bye")
				require.NoError(t, w.Close())
				require.NoError(t, cl.Close())
				require.Equal(t, "bye", <-got)
				select {
				case err := <-ended:
					require.Error(t, err)
				case <-time.After(5 * time.Second):
					t.Fatal("the session stayed open after Close")
				}
			}
		})
	}
}

// TestClientServerCloseNotAnswered: a client that reads the CLOSE of the server sends none.
func TestClientServerCloseNotAnswered(t *testing.T) {
	var mu sync.Mutex
	posts := 0
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
		switch {
		case r.Method == http.MethodPost:
			mu.Lock()
			posts++
			mu.Unlock()
		case r.URL.Query().Get("sid") == "":
			_, _ = io.WriteString(w, `0{"sid":"s","upgrades":[],"pingInterval":25000,"pingTimeout":20000}`)
		default:
			_, _ = io.WriteString(w, "1")
		}
	}))
	defer ts.Close()
	cl, err := (&Dialer{Transports: []transport.Transport{&polling.Transport{}}}).Dial(ts.URL, nil)
	require.NoError(t, err)
	_, _, err = cl.NextReader()
	require.Equal(t, io.EOF, err)
	require.NoError(t, cl.Close())
	mu.Lock()
	defer mu.Unlock()
	require.Zero(t, posts)
}

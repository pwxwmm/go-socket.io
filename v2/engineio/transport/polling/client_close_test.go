package polling

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

// dialClosing connects a client to a server whose polls and POSTs are answered by poll and
// post, which may be nil: a poll then waits for its end and a POST is answered with "ok".
// The returned function lists the POST bodies in the order in which they arrived.
func dialClosing(t *testing.T, poll, post http.HandlerFunc) (*clientConn, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var bodies []string
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", contentType)
		switch {
		case r.URL.Query().Get("sid") == "":
			var open strings.Builder
			_, _ = transport.ConnParameters{SID: "sid", PingInterval: time.Minute, PingTimeout: time.Minute}.WriteTo(&open)
			_, _ = io.WriteString(w, "0"+open.String())
		case r.Method == http.MethodPost:
			b, _ := io.ReadAll(r.Body)
			mu.Lock()
			bodies = append(bodies, string(b))
			mu.Unlock()
			if post != nil {
				post(w, r)
			}
		case poll != nil:
			poll(w, r)
		default:
			<-r.Context().Done()
		}
	}))
	t.Cleanup(s.Close)
	u, err := url.Parse(s.URL)
	require.NoError(t, err)
	conn, err := (&Transport{Client: &http.Client{}}).Dial(u, nil)
	require.NoError(t, err)
	c := conn.(*clientConn)
	t.Cleanup(func() { _ = c.Close() })
	_, err = c.Open()
	require.NoError(t, err)
	return c, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), bodies...)
	}
}

// TestClientCloseSession: the server has the CLOSE when CloseSession returns, once, and after
// the message whose POST was still in flight.
func TestClientCloseSession(t *testing.T) {
	c, posts := dialClosing(t, nil, func(http.ResponseWriter, *http.Request) { time.Sleep(50 * time.Millisecond) })
	w, err := c.NextWriter(frame.String, packet.MESSAGE)
	require.NoError(t, err)
	_, _ = io.WriteString(w, "bye")
	require.NoError(t, w.Close())

	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			assert.NoError(t, c.CloseSession())
			assert.Equal(t, []string{"4bye", "1"}, posts())
		})
	}
	wg.Wait()
	_, _, _, err = c.NextReader()
	assert.Equal(t, io.EOF, err)
	_, err = c.NextWriter(frame.String, packet.MESSAGE)
	assert.Equal(t, io.EOF, err)
}

// TestClientCloseSessionWithoutClosePacket: a connection that Close has dropped, or whose
// request failed, sends no CLOSE.
func TestClientCloseSessionWithoutClosePacket(t *testing.T) {
	t.Run("connection closed", func(t *testing.T) {
		c, posts := dialClosing(t, nil, nil)
		require.NoError(t, c.Close())
		require.NoError(t, c.CloseSession())
		assert.Empty(t, posts())
	})
	t.Run("poll failed", func(t *testing.T) {
		c, posts := dialClosing(t, func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "gone", http.StatusBadRequest) }, nil)
		_, _, _, err := c.NextReader()
		require.ErrorContains(t, err, "400")
		<-c.ctx.Done() // the reader can wake before the requests are aborted
		require.NoError(t, c.CloseSession())
		assert.Empty(t, posts())
	})
}

// TestClientCloseSessionSilentServer: a server that does not answer the CLOSE delays CloseSession by
// closeTimeout at most, and the reader not at all.
func TestClientCloseSessionSilentServer(t *testing.T) {
	c, posts := dialClosing(t, nil, func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
	start := time.Now()
	read := make(chan time.Duration, 1)
	go func() {
		_, _, _, err := c.NextReader()
		assert.Equal(t, io.EOF, err)
		read <- time.Since(start)
	}()
	require.NoError(t, c.CloseSession())
	took := time.Since(start)
	assert.GreaterOrEqual(t, took, closeTimeout)
	assert.Less(t, took, closeTimeout+2*time.Second)
	assert.Less(t, <-read, closeTimeout)
	assert.Equal(t, []string{"1"}, posts())
}

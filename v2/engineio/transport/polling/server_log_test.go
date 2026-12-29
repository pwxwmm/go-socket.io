package polling

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
)

const rejected = "engineio: request rejected"

func pollRequest(method string) *http.Request {
	r := httptest.NewRequest(method, "/?transport=polling&EIO=4&sid=abc", nil)
	r.RemoteAddr = "192.0.2.1:4000"
	return r
}

// handshakeConn returns a connection created as Transport.Accept creates it: from the
// handshake request, which carries no sid.
func handshakeConn() *serverConn {
	return newServerConn(Default, httptest.NewRequest(http.MethodGet, "/?transport=polling&EIO=4", nil))
}

// TestServerBadMethod checks the invalid-method answer: HTTP 400 with the Engine.IO
// error body code 3, and one request-rejected record.
func TestServerBadMethod(t *testing.T) {
	rec := logtest.NewRecorder()
	logtest.SetDefault(t, rec)

	conn := handshakeConn()
	w := httptest.NewRecorder()
	conn.ServeHTTP(w, pollRequest(http.MethodPut))

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.JSONEq(t, `{"code":3,"message":"Bad request"}`, w.Body.String())
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))

	got := rec.Find(rejected)
	require.Len(t, got, 1)
	assert.Equal(t, "bad method", got[0]["reason"])
	assert.Equal(t, slog.LevelWarn.String(), got[0]["level"])
	assert.Equal(t, "polling", got[0]["transport"])
	assert.Equal(t, "192.0.2.1:4000", got[0]["remote_addr"])
	assert.Equal(t, "abc", got[0]["sid"])
}

// TestServerFlushLevels checks the record that a failed poll leaves: reason "flush", at WARN
// for an overlapping poll and for the first report of a passed write deadline and at DEBUG
// for its repeats; reason "unknown sid" at DEBUG once the connection has ended.
func TestServerFlushLevels(t *testing.T) {
	poll := func(conn *serverConn, status int) {
		w := httptest.NewRecorder()
		conn.ServeHTTP(w, pollRequest(http.MethodGet))
		assert.Equal(t, status, w.Code)
	}
	const failed, refused = http.StatusInternalServerError, http.StatusBadRequest
	expired := func(conn *serverConn) {
		require.NoError(t, conn.SetWriteDeadline(time.Now().Add(-time.Second)))
	}
	levels := func(rec *logtest.Recorder) (out []string) {
		for _, m := range rec.Find(rejected) {
			assert.Equal(t, "abc", m["sid"])
			if m["reason"] == "flush" {
				assert.NotEmpty(t, m["err"])
			}
			out = append(out, m["reason"]+" "+m["level"])
		}
		return out
	}
	warn, debug, unknown := "flush "+slog.LevelWarn.String(), "flush "+slog.LevelDebug.String(), "unknown sid "+slog.LevelDebug.String()

	t.Run("failure then repeat", func(t *testing.T) {
		rec := logtest.NewRecorder()
		logtest.SetDefault(t, rec)
		conn := handshakeConn()
		expired(conn)
		poll(conn, failed)
		poll(conn, failed)
		assert.Equal(t, []string{warn, debug}, levels(rec))
	})

	t.Run("closed", func(t *testing.T) {
		rec := logtest.NewRecorder()
		logtest.SetDefault(t, rec)
		conn := handshakeConn()
		require.NoError(t, conn.Close())
		poll(conn, refused)
		assert.Equal(t, []string{unknown}, levels(rec))
	})

	t.Run("failed then closed", func(t *testing.T) {
		rec := logtest.NewRecorder()
		logtest.SetDefault(t, rec)
		conn := handshakeConn()
		expired(conn)
		poll(conn, failed)
		require.NoError(t, conn.Close())
		poll(conn, refused)
		assert.Equal(t, []string{warn, unknown}, levels(rec))
	})

	// The overlap ends the connection; the waiting poll gets its last packet and no record.
	t.Run("overlap", func(t *testing.T) {
		rec := logtest.NewRecorder()
		logtest.SetDefault(t, rec)
		conn := handshakeConn()
		done := make(chan struct{})
		go func() { defer close(done); conn.ServeHTTP(httptest.NewRecorder(), pollRequest(http.MethodGet)) }()
		w, err := conn.NextWriter(frame.String, packet.MESSAGE) // returns once that poll waits
		require.NoError(t, err)
		poll(conn, refused)
		require.ErrorContains(t, w.Close(), "overlap from client")
		<-done
		poll(conn, refused)
		assert.Equal(t, []string{warn, unknown}, levels(rec))
	})

	// An overlapping poll that arrives after a write timeout ended the payload, and before
	// a poll reported it, leaves the first report of the timeout at WARN.
	t.Run("stored failure then overlap", func(t *testing.T) {
		rec := logtest.NewRecorder()
		logtest.SetDefault(t, rec)
		conn := handshakeConn()
		t.Cleanup(func() { _ = conn.Close() })
		first := make(chan struct{})
		go func() { defer close(first); poll(conn, failed) }()
		w, err := conn.NextWriter(frame.String, packet.MESSAGE) // returns once that poll waits
		require.NoError(t, err)
		expired(conn)
		_, err = conn.NextWriter(frame.String, packet.MESSAGE)
		require.ErrorContains(t, err, "timeout", "the write timeout ends the payload")
		poll(conn, refused) // overlaps the first poll and wakes it, which reports the timeout
		<-first
		_ = w.Close()
		poll(conn, refused)
		assert.Equal(t, []string{warn, warn, unknown}, levels(rec))
		errs := rec.Find(rejected)
		assert.Contains(t, errs[0]["err"], "overlap")
		assert.Contains(t, errs[1]["err"], "timeout")
	})

	t.Run("read failure then closed", func(t *testing.T) {
		rec := logtest.NewRecorder()
		logtest.SetDefault(t, rec)
		conn := handshakeConn()
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(-time.Second)))
		require.Error(t, conn.FeedIn(strings.NewReader("4hello")))
		require.NoError(t, conn.Close())
		poll(conn, refused)
		assert.Equal(t, []string{unknown}, levels(rec))
	})
}

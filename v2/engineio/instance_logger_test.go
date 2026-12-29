package engineio_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// post sends body as a polling POST of the session sid and returns the status.
func post(t *testing.T, url, sid, body string) int {
	t.Helper()
	resp, err := http.Post(url+"/?EIO=4&transport=polling&sid="+sid, "text/plain; charset=UTF-8", strings.NewReader(body))
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	return resp.StatusCode
}

// renamed is a transport of an application around polling.
type renamed struct{ *polling.Transport }

func (renamed) Name() string { return "renamed" }

// TestInstanceLogger runs two servers and two dialers of one process that share their
// transports, each with its own logger, and makes the same failures in one after another. The
// records of a failure reach only the logger of the instance it belongs to, and none reaches
// slog.Default, which has no record at all: logtest.SetDefault waits until the connections of
// earlier tests, which can write there, have ended. The options, the shared transports and the
// package defaults stay as they were. Not parallel: it sets slog.Default.
func TestInstanceLogger(t *testing.T) {
	global := logtest.NewRecorder()
	logtest.SetDefault(t, global)

	shared := []transport.Transport{
		&polling.Transport{Client: &http.Client{}}, renamed{polling.Default}, &websocket.Transport{},
	}
	pollingBefore, websocketBefore := *shared[0].(*polling.Transport), *shared[2].(*websocket.Transport)
	pollingDefault, websocketDefault := *polling.Default, *websocket.Default

	recs := map[string]*logtest.Recorder{}
	newLogger := func(name string) *slog.Logger {
		recs[name] = logtest.NewRecorder()
		return slog.New(recs[name])
	}
	servers, dialers := map[string]*guardFixture{}, map[string]*client.Dialer{}
	for _, name := range []string{"server 1", "server 2"} {
		opts := &engineio.Options{Logger: newLogger(name), Transports: shared}
		before := *opts
		servers[name] = serve(t, opts)
		require.True(t, reflect.DeepEqual(before, *opts), "NewServer changed the options")
	}
	for _, name := range []string{"dialer 1", "dialer 2"} {
		dialers[name] = &client.Dialer{Logger: newLogger(name), Transports: shared[:1]}
	}

	// got waits until the logger of the instance name has a record msg that match accepts. The
	// check after all failures finds a record that went to another logger: every instance has
	// the same failures, so each has each record once.
	type record struct {
		name, msg string
		match     func(m map[string]string) bool
	}
	var records []record
	count := func(name string, r record) (n int) {
		for _, m := range recs[name].Find(r.msg) {
			if r.match(m) {
				n++
			}
		}
		return n
	}
	got := func(t *testing.T, name, msg string, match func(m map[string]string) bool) {
		t.Helper()
		r := record{name, msg, match}
		records = append(records, r)
		require.Eventually(t, func() bool { return count(name, r) > 0 }, 5*time.Second, time.Millisecond,
			"%s has no %q: %v", name, msg, recs[name].Find(""))
	}
	reason := func(want string) func(map[string]string) bool {
		return func(m map[string]string) bool { return m["reason"] == want }
	}
	anyRecord := func(map[string]string) bool { return true }

	for _, name := range []string{"server 1", "server 2"} {
		f := servers[name]
		t.Run(name, func(t *testing.T) {
			t.Run("rejected handshake", func(t *testing.T) {
				resp, err := http.Get(f.url + "/?EIO=3&transport=polling")
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())
				got(t, name, "engineio: request rejected", reason("bad eio"))
			})
			t.Run("malformed poll", func(t *testing.T) {
				conn := f.openPolling(t)
				require.Equal(t, http.StatusBadRequest, post(t, f.url, conn.ID(), "9"))
				require.Error(t, readAll(conn))
				got(t, name, "engineio: post payload failed", anyRecord)
				got(t, name, "engineio: session close", func(m map[string]string) bool {
					return m["sid"] == conn.ID() && m["reason"] == "transport error"
				})
			})
			t.Run("poll of a closed session", func(t *testing.T) {
				conn := f.openPolling(t)
				require.NoError(t, conn.Close())
				resp, err := http.Get(f.url + "/?EIO=4&transport=polling&sid=" + conn.ID())
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())
				got(t, name, "engineio: request rejected", func(m map[string]string) bool {
					return m["sid"] == conn.ID() && m["reason"] == "unknown sid"
				})
			})
			t.Run("transport of the application", func(t *testing.T) {
				resp, err := http.Get(f.url + "/?EIO=4&transport=renamed")
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())
				conn := f.accept(t)
				req, err := http.NewRequest(http.MethodPut, f.url+"/?EIO=4&transport=renamed&sid="+conn.ID(), nil)
				require.NoError(t, err)
				resp, err = http.DefaultClient.Do(req)
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())
				badMethod := func(sid string) func(map[string]string) bool {
					return func(m map[string]string) bool { return m["sid"] == sid && m["reason"] == "bad method" }
				}
				got(t, name, "engineio: request rejected", badMethod(conn.ID()))

				old := f.openPolling(t) // the same request as an upgrade of this session
				req.URL.RawQuery = "EIO=4&transport=renamed&sid=" + old.ID()
				resp, err = http.DefaultClient.Do(req)
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())
				got(t, name, "engineio: request rejected", badMethod(old.ID()))
			})
			t.Run("malformed frame", func(t *testing.T) {
				ws := dialRaw(t, websocket.Default, f.url)
				conn := f.accept(t)
				writePacket(t, ws, packet.PING, "") // only the server sends PING
				require.Error(t, readAll(conn))
				got(t, name, "engineio: session close", func(m map[string]string) bool {
					return m["sid"] == conn.ID() && m["transport"] == "websocket" && m["err"] != ""
				})
			})
			t.Run("failed upgrade", func(t *testing.T) {
				conn := f.openPolling(t)
				ws, err := f.dial(t, conn.ID(), nil)
				require.NoError(t, err)
				require.NoError(t, ws.Close())
				got(t, name, "engineio: upgrade probe failed", func(m map[string]string) bool { return m["sid"] == conn.ID() })
			})
		})
	}

	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "down", http.StatusInternalServerError)
	}))
	defer broken.Close()
	for _, name := range []string{"dialer 1", "dialer 2"} {
		d := dialers[name]
		t.Run(name, func(t *testing.T) {
			before := *d
			t.Run("invalid URL", func(t *testing.T) {
				_, err := d.Dial("http://[::1", nil)
				require.Error(t, err)
				got(t, name, "engineio: parse url failed", anyRecord)
			})
			t.Run("failed dial", func(t *testing.T) {
				_, err := d.Dial(broken.URL, nil)
				require.Error(t, err)
				got(t, name, "engineio: transport dial failed", anyRecord)
				got(t, name, "engineio: get request failed", anyRecord) // of the polling connection
			})
			t.Run("client", func(t *testing.T) {
				bodies := make(chan string, 1)
				bodies <- `0{"sid":"x","upgrades":[],"pingInterval":25000,"pingTimeout":20000}`
				ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
					select {
					case body := <-bodies:
						_, _ = io.WriteString(w, body)
					default:
						_, _ = io.WriteString(w, "9") // malformed
					}
				}))
				defer ts.Close()
				cl, err := d.Dial(ts.URL, nil)
				require.NoError(t, err)
				defer func() { _ = cl.Close() }()
				require.Error(t, readAll(cl))
				got(t, name, "engineio: get response unusable", anyRecord)
			})
			require.True(t, reflect.DeepEqual(before, *d), "Dial changed the dialer")
		})
	}

	require.Empty(t, global.Find(""), "records of slog.Default")
	for _, r := range records {
		require.Equal(t, 1, count(r.name, r), "%q of %s", r.msg, r.name)
		for other, rec := range recs {
			if other[:6] != r.name[:6] { // a dialer and a server have no message in common
				require.Empty(t, rec.Find(r.msg), "%q of %s in %s", r.msg, r.name, other)
			}
		}
	}

	require.True(t, reflect.DeepEqual(pollingBefore, *shared[0].(*polling.Transport)))
	require.True(t, reflect.DeepEqual(websocketBefore, *shared[2].(*websocket.Transport)))
	require.True(t, reflect.DeepEqual(pollingDefault, *polling.Default))
	require.True(t, reflect.DeepEqual(websocketDefault, *websocket.Default))
}

// TestInstanceLoggerDefault: without a logger, the records of a server, its sessions, its
// transports and a dialer go to the slog.Default of the time of the record, also when
// slog.SetDefault comes after NewServer and after the session has opened. Not parallel.
func TestInstanceLoggerDefault(t *testing.T) {
	first, later := logtest.NewRecorder(), logtest.NewRecorder()
	logtest.SetDefault(t, first)
	f := serve(t, &engineio.Options{})
	d := &client.Dialer{Transports: []transport.Transport{polling.Default}}
	conn := f.openPolling(t)
	require.Len(t, first.Wait(t, "engineio: session open"), 1)

	slog.SetDefault(slog.New(later))
	n := len(first.Find(""))
	require.Equal(t, http.StatusBadRequest, post(t, f.url, conn.ID(), "9"))
	require.Error(t, readAll(conn))
	resp, err := http.Get(f.url + "/?EIO=3")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	_, err = d.Dial("http://[::1", nil)
	require.Error(t, err)

	require.Equal(t, conn.ID(), later.Wait(t, "engineio: session close")[0]["sid"])
	for _, msg := range []string{"engineio: post payload failed", "engineio: request rejected", "engineio: parse url failed"} {
		later.Wait(t, msg)
	}
	require.Len(t, first.Find(""), n, "a record went to the earlier default")
}

// TestInstanceLoggerHandler: the logger of an instance keeps its attributes and its groups.
// The level of its handler decides alone, for each instance, until logger.Level does for all.
// Not parallel: it sets logger.Level.
func TestInstanceLoggerHandler(t *testing.T) {
	prev := logger.Level.Level()
	logger.Level.Set(logger.LevelUnset)
	t.Cleanup(func() { logger.Level.Set(prev) })

	var debug, warn bytes.Buffer
	handler := func(buf *bytes.Buffer, level slog.Level) *slog.Logger {
		h := slog.NewTextHandler(buf, &slog.HandlerOptions{Level: level})
		return slog.New(h).With("app", "chat").WithGroup("eio")
	}
	unknownSID := func(l *slog.Logger) {
		srv := engineio.NewServer(&engineio.Options{Logger: l}) // logs on this goroutine only
		srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=polling&sid=none", nil))
	}
	dial := func(l *slog.Logger) {
		_, err := (&client.Dialer{Logger: l}).Dial("http://[::1", nil)
		require.Error(t, err)
	}
	for _, run := range []func(*slog.Logger){unknownSID, dial} { // each logs at DEBUG
		debug.Reset()
		warn.Reset()
		run(handler(&debug, slog.LevelDebug))
		run(handler(&warn, slog.LevelWarn))
		require.Regexp(t, `level=DEBUG .* app=chat eio\.`, debug.String())
		require.Empty(t, warn.String())

		logger.Level.Set(slog.LevelDebug)
		run(handler(&warn, slog.LevelWarn))
		require.Regexp(t, `level=DEBUG .* app=chat eio\.`, warn.String())
		logger.Level.Set(slog.LevelError)
		debug.Reset()
		run(handler(&debug, slog.LevelDebug))
		require.Empty(t, debug.String())
		logger.Level.Set(logger.LevelUnset)
	}
}

// TestInstanceLoggerSecrets: no record of a server or a client has the payload, a cookie, the
// Authorization header or the credentials of a URL, at any level.
func TestInstanceLoggerSecrets(t *testing.T) {
	const secret = "s3cret"
	rec := logtest.NewRecorder()
	header := http.Header{"Cookie": {"session=" + secret}, "Authorization": {"Bearer " + secret}}
	f := serve(t, &engineio.Options{Logger: slog.New(rec)})
	do := func(method, query, body string) {
		req, err := http.NewRequest(method, f.url+"/?token="+secret+"&"+query, strings.NewReader(body))
		require.NoError(t, err)
		req.Header = header.Clone()
		req.Header.Set("Content-Type", "text/plain; charset=UTF-8")
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
	}
	conn := f.openPolling(t)
	do(http.MethodGet, "EIO=3", "")
	do(http.MethodPut, "EIO=4&transport=polling&sid="+conn.ID(), secret)
	do(http.MethodPost, "EIO=4&transport=polling&sid="+conn.ID(), secret) // malformed
	require.Error(t, readAll(conn))
	do(http.MethodGet, "EIO=4&transport=polling&sid="+conn.ID(), "")
	do(http.MethodGet, "EIO=4&transport=websocket", "")
	rec.Wait(t, "engineio: session close")

	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("transport") == "polling" {
			w.Header().Set("Location", "http://127.0.0.1:1/?token="+secret+"%zz")
		}
		w.Header().Set("Set-Cookie", "session="+secret)
		w.WriteHeader(http.StatusFound)
	}))
	defer redirect.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0") // an address that refuses connections
	require.NoError(t, err)
	refused := l.Addr().String()
	require.NoError(t, l.Close())
	for _, tr := range []transport.Transport{polling.Default, websocket.Default, failingDial{
		fmt.Errorf("invalid proxy address %q", "user:"+secret+"@proxy")}} {
		d := client.Dialer{Logger: slog.New(rec), Transports: []transport.Transport{tr, tr}} // WARN and DEBUG
		for _, target := range []string{
			"http://user:" + secret + "@" + refused + "/?token=" + secret,
			redirect.URL + "/?token=" + secret,
			"http://user:" + secret + "/x@host/",
			"http://user:pass@[" + secret,
		} {
			_, err := d.Dial(target, header)
			require.Error(t, err)
		}
	}
	require.NotEmpty(t, rec.Find("engineio: transport dial failed"))
	for _, m := range rec.Find("") {
		require.NotContains(t, fmt.Sprint(m), secret)
	}
}

// failingDial is a transport of an application whose Dial fails with err.
type failingDial struct{ err error }

func (failingDial) Name() string { return "failing" }
func (failingDial) Accept(http.ResponseWriter, *http.Request) (transport.Conn, error) {
	return nil, errors.ErrUnsupported
}
func (d failingDial) Dial(*url.URL, http.Header) (transport.Conn, error) { return nil, d.err }

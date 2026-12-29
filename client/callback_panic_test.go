package client_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	socketio "github.com/sshaplygin/go-socket.io"
	"github.com/sshaplygin/go-socket.io/client"
	"github.com/sshaplygin/go-socket.io/engineio/transport/websocket"
)

// logRecords is a JSON log sink that a test reads while the client still writes.
type logRecords struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (r *logRecords) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.buf.Write(p)
}

func (r *logRecords) logger() *slog.Logger { return slog.New(slog.NewJSONHandler(r, nil)) }

// with returns the records whose message is msg.
func (r *logRecords) with(t *testing.T, msg string) (found []map[string]any) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, line := range strings.Split(strings.TrimSpace(r.buf.String()), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &record), line)
		if record["msg"] == msg {
			found = append(found, record)
		}
	}
	return found
}

func requirePanicRecord(t *testing.T, records []map[string]any, nsp, err string) {
	t.Helper()
	require.Len(t, records, 1)
	require.Equal(t, "WARN", records[0]["level"])
	require.Equal(t, nsp, records[0]["nsp"])
	require.Equal(t, err, records[0]["err"])
	require.Contains(t, records[0]["stack"], "callback_panic_test.go")
}

// A panic in OnDisconnect ends neither the process nor the disconnect: it is reported
// once, to OnError or to the log, and the client connects again afterwards.
func TestClientOnDisconnectPanicIsReported(t *testing.T) {
	type ends struct {
		cl   *client.Client
		conn client.Conn
		srv  socketio.Conn
	}
	for _, tc := range []struct {
		name, reason string
		reconnects   bool // without a call of Connect
		end          func(ends) error
	}{
		{"server namespace disconnect", "io server disconnect", false, func(e ends) error { return e.srv.Close() }},
		{"transport loss", "transport close", true, func(e ends) error { return e.srv.EngineConn().Close() }},
		{"Socket.Close", "io client disconnect", false, func(e ends) error { return e.cl.Socket("/").Close() }},
		{"Client.Close", "io client disconnect", false, func(e ends) error { return e.cl.Close() }},
		{"Conn.Close", "io client disconnect", false, func(e ends) error { return e.conn.Close() }},
	} {
		for _, handled := range []bool{true, false} {
			t.Run(tc.name+map[bool]string{true: "/OnError", false: "/log"}[handled], func(t *testing.T) {
				srvConns := make(chan socketio.Conn, 2)
				ts := newTestServer(t, func(s *socketio.Server) {
					s.OnConnect("/", func(c socketio.Conn) error { srvConns <- c; return nil })
				}, steadyPing...)
				var records logRecords
				cl, err := client.New(ts.URL, client.WithTransports(websocket.Default), client.WithReconnection(tc.reconnects), client.WithReconnectionDelay(10*time.Millisecond), client.WithLogger(records.logger()))
				require.NoError(t, err)
				t.Cleanup(func() { _ = cl.Close() })

				conns, reasons, errs := make(chan client.Conn, 2), make(chan string, 4), make(chan error, 4)
				var calls atomic.Int32
				cl.OnConnect(func(c client.Conn) error { conns <- c; return nil })
				cl.OnDisconnect(func(_ client.Conn, reason string) {
					reasons <- reason
					if calls.Add(1) == 1 {
						panic("boom")
					}
				})
				if handled {
					cl.OnError(func(c client.Conn, err error) {
						if c == nil {
							err = errors.Join(err, errors.New("OnError got a nil Conn"))
						}
						errs <- err
					})
				}
				require.NoError(t, cl.Connect())
				e := ends{cl, recv(t, conns, "OnConnect"), recv(t, srvConns, "server OnConnect")}

				ended := make(chan error, 1)
				go func() { ended <- tc.end(e) }()
				require.NoError(t, recv(t, ended, "the end of the connection"))
				require.Equal(t, tc.reason, recv(t, reasons, "OnDisconnect"))
				if handled {
					err := recv(t, errs, "the panic report")
					var panicked *socketio.PanicError
					require.ErrorAs(t, err, &panicked)
					require.EqualError(t, err, "disconnect callback: panic: boom")
					require.Equal(t, "boom", panicked.Value)
					require.Contains(t, string(panicked.Stack), "callback_panic_test.go")
				}

				if !tc.reconnects {
					require.NoError(t, cl.Connect())
				}
				recv(t, conns, "OnConnect after the panic")
				require.EqualValues(t, 1, calls.Load(), "OnDisconnect calls")
				require.Empty(t, errs, "a second report")
				if handled {
					require.Empty(t, records.with(t, "socketio: handler panic"))
				} else {
					requirePanicRecord(t, records.with(t, "socketio: handler panic"), "/", "disconnect callback: panic: boom")
				}
			})
		}
	}
}

// A panic in OnError is logged and ends neither the process nor what the client was doing.
func TestClientOnErrorPanicIsLogged(t *testing.T) {
	connect := func(t *testing.T, records *logRecords, setup func(*client.Client)) (*client.Client, client.Conn) {
		ts := newTestServer(t, func(s *socketio.Server) {
			s.OnConnect("/", func(socketio.Conn) error { return nil })
			s.OnConnect("/refused", func(socketio.Conn) error { return errors.New("rejected") })
			s.OnEvent("/", "echo", func(_ socketio.Conn, v string) string { return v })
			s.OnEvent("/", "drop", func(c socketio.Conn) { _ = c.EngineConn().Close() })
		}, steadyPing...)
		cl, err := client.New(ts.URL, client.WithTransports(websocket.Default), client.WithReconnection(false), client.WithLogger(records.logger()))
		require.NoError(t, err)
		t.Cleanup(func() { _ = cl.Close() })
		conns := make(chan client.Conn, 1)
		cl.OnConnect(func(c client.Conn) error { conns <- c; return nil })
		setup(cl)
		require.NoError(t, cl.Connect())
		return cl, recv(t, conns, "OnConnect")
	}
	requireUsable := func(t *testing.T, cl *client.Client) {
		t.Helper()
		replies := make(chan string, 1)
		cl.Emit("echo", "still here", func(v string) { replies <- v })
		require.Equal(t, "still here", recv(t, replies, "an ACK after the panic"))
	}

	t.Run("rejected namespace", func(t *testing.T) {
		var records logRecords
		called := make(chan struct{}, 1)
		cl, _ := connect(t, &records, func(cl *client.Client) {
			cl.Socket("/refused").OnError(func(client.Conn, error) { called <- struct{}{}; panic("boom") })
		})
		recv(t, called, "OnError")
		// The reader waits for OnError, so the ACK follows the record.
		requireUsable(t, cl)
		requirePanicRecord(t, records.with(t, "socketio: error handler panic"), "/refused", "panic: boom")
	})

	t.Run("disconnecting listener and OnDisconnect", func(t *testing.T) {
		var records logRecords
		reported, reasons := make(chan string, 4), make(chan string, 1)
		cl, _ := connect(t, &records, func(cl *client.Client) {
			cl.OnEvent("disconnecting", func(client.Conn, string) { panic("in listener") })
			cl.OnDisconnect(func(_ client.Conn, reason string) { reasons <- reason; panic("in OnDisconnect") })
			cl.OnError(func(_ client.Conn, err error) { reported <- err.Error(); panic("boom") })
		})
		cl.Emit("drop")
		require.Contains(t, recv(t, reported, "the listener's panic"), "in listener")
		require.Equal(t, "transport close", recv(t, reasons, "OnDisconnect"))
		require.Equal(t, "disconnect callback: panic: in OnDisconnect", recv(t, reported, "the panic of OnDisconnect"))
		require.NoError(t, cl.Connect())
		requireUsable(t, cl)
		require.Len(t, records.with(t, "socketio: error handler panic"), 2)
		require.Empty(t, reported)
	})

	t.Run("local Emit", func(t *testing.T) {
		var records logRecords
		cl, conn := connect(t, &records, func(cl *client.Client) {
			cl.OnEvent("error", func(client.Conn) { panic("in listener") })
			cl.OnError(func(client.Conn, error) { panic("boom") })
		})
		require.NotPanics(t, func() { conn.Emit("error") })
		requireUsable(t, cl)
		requirePanicRecord(t, records.with(t, "socketio: error handler panic"), "/", "panic: boom")
	})
}

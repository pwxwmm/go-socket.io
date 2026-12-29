package internal

import (
	"io"
	"log/slog"
)

// SetLogger gives conn, a connection that a polling transport has accepted or dialed, the
// logger of its server or client, before any other goroutine sees conn. It does nothing for
// another connection: the websocket transport logs nothing, and a transport of the
// application has its own logger. Package polling sets it; engineio.Server and client.Dialer
// call it.
var SetLogger func(conn io.Closer, log *slog.Logger)

package internal

import (
	"io"
	"net/http"
)

// SetHandshake gives session, a *session.Session, the request that opens it, before any
// other goroutine sees the session. Package session sets it; engineio.Server calls it.
var SetHandshake func(session io.Closer, r *http.Request)

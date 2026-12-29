package internal

import (
	"errors"
	"io"
	"log/slog"
	"regexp"
)

// SetLogger gives conn, a connection that a polling transport has accepted or dialed, the
// logger of its server or client, before any other goroutine sees conn. It does nothing for
// another connection: the websocket transport logs nothing, and a transport of the
// application has its own logger. Package polling sets it; engineio.Server and client.Dialer
// call it.
var SetLogger func(conn io.Closer, log *slog.Logger)

// credentials matches the user information, the query and the fragment of the URLs in an
// error text. net/http quotes a URL, so the match ends at the closing quote, and without
// one at the end of the text.
var credentials = regexp.MustCompile(`[^\s"/]*@|[?#](?:\\.|[^"\\])*`)

// LogErr returns err for the err attribute of a record. The error of an HTTP request has the
// URL in its text, whose user information and query can hold credentials: LogErr leaves them
// out. The result matches with errors.Is what err matches, and it does not unwrap to err,
// so that a handler that prints the chain does not find the URL either. Call it only when the
// record is enabled.
func LogErr(err error) error {
	return loggedError{text: credentials.ReplaceAllString(err.Error(), ""), err: err}
}

type loggedError struct {
	text string
	err  error
}

func (e loggedError) Error() string        { return e.text }
func (e loggedError) Is(target error) bool { return errors.Is(e.err, target) }

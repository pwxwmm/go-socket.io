package internal

import (
	"errors"
	"fmt"
	"io"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestLogErr: the text for a record has no user information, query or fragment of a URL, the
// error matches what the original matches, and it does not lead to the original.
func TestLogErr(t *testing.T) {
	get := func(u string, err error) error { return &url.Error{Op: "Get", URL: u, Err: err} }
	refused := errors.New("dial tcp 127.0.0.1:1: connection refused")
	for _, tc := range []struct {
		err  error
		want string
	}{
		{refused, refused.Error()},
		{get("http://user:pw@host:1/engine.io/?EIO=4&token=x", refused), `Get "http://host:1/engine.io/": ` + refused.Error()},
		{fmt.Errorf("timeout: %w", get("http://host/#x", refused)), `timeout: Get "http://host/": ` + refused.Error()},
		{get(`http://host/?a="b c"`, refused), `Get "http://host/": ` + refused.Error()},
		{get("http://host/", errors.New(`failed to parse Location header "/x?token=%zz": bad`)), `Get "http://host/": failed to parse Location header "/x": bad`},
		{errors.New(`invalid proxy address "user:pw@host"`), `invalid proxy address "host"`},
		{errors.New("no quotes http://host/x?token=a b"), "no quotes http://host/x"},
	} {
		require.Equal(t, tc.want, LogErr(tc.err).Error())
	}

	err := LogErr(get("http://host/?token=x", io.ErrUnexpectedEOF))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.NoError(t, errors.Unwrap(err), "a handler that prints the chain finds the URL")
}

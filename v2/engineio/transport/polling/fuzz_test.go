package polling

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
)

// countingBody is a POST body that hands out at most chunk bytes a read and counts the
// bytes the server consumed.
type countingBody struct {
	r     io.Reader
	chunk int
	n     int
}

func (b *countingBody) Read(p []byte) (int, error) {
	if len(p) > b.chunk {
		p = p[:b.chunk]
	}
	n, err := b.r.Read(p)
	b.n += n
	return n, err
}

// overLimitRead is the number of bytes a POST body over the limit may be read past the
// limit: the one byte that tells an oversized body from an exact-sized one.
const overLimitRead = 1

// FuzzServerPost sends an arbitrary body as one polling POST to a server connection
// and reads the packets the session would read. A body the server accepts delivers
// packets that re-encode to the body; a rejected body delivers none. A body over the
// limit is answered 413 after at most limit+overLimitRead bytes were read, and none
// when its Content-Length announces the size; a body within the limit is accepted
// exactly when the polling codec decodes it.
func FuzzServerPost(f *testing.F) {
	for _, seed := range []struct {
		body  string
		limit uint16
	}{
		{"4hello", 64}, {"4a\x1e4b\x1e2probe\x1e6", 64}, {"bAQID\x1e4\xc3\xa9", 64}, {"0\x1e1\x1e3\x1e5", 64},
		{"4abcdefg", 8}, {"4abcdefgh", 8}, {"bAQID", 5}, {"bAQID", 4}, // exactly the limit, then one byte over
		{"", 64}, {"4a\x1e\x1e4b", 64}, {"4ok\x1e", 64}, {"7", 64}, {"9:4abcd", 64}, // malformed
		{"b!", 64}, {"bAQI", 64}, {"bAQ=\n", 64}, {"4\xff", 64}, {"4\xe2\x82", 64}, // bad base64 or UTF-8
	} {
		for _, announce := range []bool{true, false} {
			f.Add([]byte(seed.body), seed.limit-1, uint8(0), announce)
			f.Add([]byte(seed.body), seed.limit-1, uint8(2), announce)
		}
	}
	f.Add(bytes.Repeat([]byte("4"), 4096), uint16(15), uint8(255), false) // far over the limit
	f.Fuzz(func(t *testing.T, body []byte, limit uint16, chunk uint8, announce bool) {
		maxPayload := int(limit)%512 + 1
		conn := newServerConn(&Transport{MaxPayload: maxPayload}, httptest.NewRequest(http.MethodGet, "/", nil))
		if err := conn.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
			t.Fatal(err)
		}

		var got []payload.Packet
		done := make(chan struct{})
		go func() { // the session's reader: until Close, below
			defer close(done)
			for {
				ft, pt, r, err := conn.NextReader()
				if err != nil {
					return
				}
				data, err := io.ReadAll(r)
				if err != nil {
					t.Error(err)
				}
				got = append(got, payload.Packet{Frame: ft, Type: pt, Data: data})
				_ = r.Close() // after the last packet this releases the POST
			}
		}()

		src := &countingBody{r: bytes.NewReader(body), chunk: int(chunk) + 1}
		length := int64(-1) // a chunked body: only the reader can enforce the limit
		if announce {
			length = int64(len(body))
		}
		posted := make(chan *httptest.ResponseRecorder, 1)
		go func() { posted <- serverPost(conn, "text/plain;charset=UTF-8", src, length) }()
		var rec *httptest.ResponseRecorder
		select {
		case rec = <-posted:
		case <-time.After(5 * time.Second):
			t.Fatal("the POST was not answered in 5s")
		}
		_ = conn.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("the reader did not stop in 5s after Close")
		}

		if len(body) > maxPayload {
			if rec.Code != http.StatusRequestEntityTooLarge || got != nil {
				t.Fatalf("body of %d bytes over the limit %d: status %d, packets %+v", len(body), maxPayload, rec.Code, got)
			}
			if bound := maxPayload + overLimitRead; src.n > bound || announce && src.n != 0 {
				t.Fatalf("read %d bytes of a body of %d over the limit %d (announced %v)", src.n, len(body), maxPayload, announce)
			}
			return
		}
		_, decodeErr := payload.Decode(body, maxPayload)
		switch rec.Code {
		case http.StatusOK:
			wire, err := payload.Encode(got, maxPayload)
			if err != nil || !bytes.Equal(wire, body) || rec.Body.String() != "ok" {
				t.Fatalf("accepted %q delivers %+v, re-encoded %q, %v; answer %q", body, got, wire, err, rec.Body)
			}
		case http.StatusBadRequest:
			if got != nil || decodeErr == nil {
				t.Fatalf("rejected %q delivers %+v; the codec accepts it: %v", body, got, decodeErr == nil)
			}
		default:
			t.Fatalf("body %q within the limit %d: status %d", body, maxPayload, rec.Code)
		}
		if (rec.Code == http.StatusOK) != (decodeErr == nil) {
			t.Fatalf("body %q: status %d, codec error %v", body, rec.Code, decodeErr)
		}
	})
}

package websocket

import (
	"bytes"
	"errors"
	"io"
	"net/url"
	"testing"

	"github.com/gobwas/ws"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
)

// sourceConn is a sinkConn whose reads come from src, as frames from a peer.
type sourceConn struct {
	sinkConn
	src io.Reader
}

func (c sourceConn) Read(p []byte) (int, error) { return c.src.Read(p) }

// peerFrames encodes fs as a peer sends them, masked with a fixed key when masked is
// set. Unlike frames, it leaves the payloads of fs unchanged and its output is the same
// on every run.
func peerFrames(masked bool, fs ...ws.Frame) []byte {
	var b bytes.Buffer
	for _, f := range fs {
		if masked {
			f = ws.MaskFrameWith(f, [4]byte{0x37, 0xfa, 0x21, 0x3d})
		}
		_ = ws.WriteFrame(&b, f)
	}
	return b.Bytes()
}

// countingReader counts the bytes read from r.
type countingReader struct {
	r io.Reader
	n int
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += n
	return n, err
}

// peerMessages is the reference reading of a frame stream: the data messages it
// carries, reassembled and unmasked, with their opcodes. When a message's data, counted
// over its frames, exceeds limit, tooLarge is the index of that message and tooLargeAt
// the offset just past the header that exceeds it; the reading stops there. Otherwise
// tooLarge is -1. It checks no other rule: frames that a conforming reader rejects are
// read as they come.
type peerMessages struct {
	ops        []ws.OpCode
	msgs       [][]byte
	tooLarge   int
	tooLargeAt int
}

func readPeerMessages(data []byte, limit int) peerMessages {
	m := peerMessages{tooLarge: -1}
	r := bytes.NewReader(data)
	var op ws.OpCode
	var msg []byte
	var total int64
	for {
		h, err := ws.ReadHeader(r)
		if err != nil {
			return m
		}
		if !h.OpCode.IsControl() {
			if h.OpCode != ws.OpContinuation {
				op, msg, total = h.OpCode, nil, 0
			}
			if total += h.Length; total > int64(limit) {
				m.tooLarge, m.tooLargeAt = len(m.msgs), len(data)-r.Len()
				return m
			}
		}
		if h.Length > int64(r.Len()) {
			return m
		}
		body := make([]byte, h.Length)
		_, _ = io.ReadFull(r, body)
		if h.OpCode.IsControl() {
			continue
		}
		if h.Masked {
			ws.Cipher(body, h.Mask, 0)
		}
		if msg = append(msg, body...); h.Fin {
			m.ops, m.msgs = append(m.ops, op), append(m.msgs, msg)
		}
	}
}

// FuzzNextReader reads arbitrary bytes, as frames from a peer, through the NextReader of
// a connection, in both endpoint roles. Each packet it returns re-encodes to the data
// message that carried it, else the message is rejected. A message whose data exceeds
// the limit is rejected once the header that exceeds it has been read, before any of
// that frame's data: it is never buffered whole.
func FuzzNextReader(f *testing.F) {
	text := func(s string) ws.Frame { return ws.NewTextFrame([]byte(s)) }
	part := func(op ws.OpCode, fin bool, s string) ws.Frame { return ws.NewFrame(op, fin, []byte(s)) }
	for _, seed := range []struct {
		fs    []ws.Frame
		limit uint16
	}{
		{[]ws.Frame{text("4hello")}, 64},
		{[]ws.Frame{text("4a"), text("6"), text("3probe"), text("5")}, 64},
		{[]ws.Frame{ws.NewBinaryFrame([]byte{0, 1, 2}), ws.NewBinaryFrame(nil), text("bAQID")}, 64},
		{[]ws.Frame{part(ws.OpText, false, "4ab"), ws.NewPingFrame([]byte("p")), part(ws.OpContinuation, true, "cd")}, 64},
		{[]ws.Frame{text("4abcdefg")}, 8},                                                       // exactly the limit
		{[]ws.Frame{text("4abcdefgh")}, 8},                                                      // one byte over
		{[]ws.Frame{part(ws.OpText, false, "4abcd"), part(ws.OpContinuation, true, "efgh")}, 8}, // over across fragments
		{[]ws.Frame{part(ws.OpBinary, false, "1234"), ws.NewPongFrame(nil), part(ws.OpContinuation, true, "56789")}, 8},
		{[]ws.Frame{text("4ok"), ws.NewBinaryFrame(bytes.Repeat([]byte{7}, 200))}, 64},
		{[]ws.Frame{text("")}, 64}, {[]ws.Frame{text("7")}, 64}, {[]ws.Frame{text("b!")}, 64}, // invalid packets
		{[]ws.Frame{text("bAQI")}, 64}, {[]ws.Frame{text("bAQ=\n")}, 64}, {[]ws.Frame{part(ws.OpText, true, "4\xff")}, 64},
		{[]ws.Frame{part(ws.OpContinuation, true, "4x")}, 64},
		{[]ws.Frame{text("4ok"), ws.NewCloseFrame(ws.NewCloseFrameBody(ws.StatusNormalClosure, "")), text("4late")}, 64},
	} {
		f.Add(peerFrames(true, seed.fs...), seed.limit-1, false)
		f.Add(peerFrames(false, seed.fs...), seed.limit-1, true)
	}
	f.Add([]byte{0x81, 0xff, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1, 2, 3, 4}, uint16(63), false) // 2^63-1 announced
	f.Add([]byte{0x81, 0x84, 1, 2, 3}, uint16(63), false)                                                    // truncated
	f.Fuzz(func(t *testing.T, data []byte, limit uint16, clientSide bool) {
		maxBytes := int(limit)%512 + 1
		src := &countingReader{r: bytes.NewReader(data)}
		c, err := newConn(sourceConn{src: src}, nil, clientSide, url.URL{}, nil, maxBytes, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		want := readPeerMessages(data, maxBytes)
		for i := 0; ; i++ {
			ft, pt, r, err := c.NextReader()
			if err != nil {
				if r != nil {
					t.Fatalf("message %d: reader with error %v", i, err)
				}
				if i == want.tooLarge && src.n > want.tooLargeAt {
					t.Fatalf("message %d over the limit %d: read %d bytes, the header that exceeds it ends at %d",
						i, maxBytes, src.n, want.tooLargeAt)
				}
				if errors.Is(err, ErrTooLarge) && i != want.tooLarge {
					t.Fatalf("message %d rejected as too large, the reference finds message %d over %d", i, want.tooLarge, maxBytes)
				}
				if _, _, _, again := c.NextReader(); again == nil {
					t.Fatal("read succeeded on a failed connection")
				}
				return
			}
			if i >= len(want.msgs) {
				t.Fatalf("message %d read; the reference finds %d", i, len(want.msgs))
			}
			got, _ := io.ReadAll(r)
			wantFrame := frame.String
			if want.ops[i] == ws.OpBinary {
				wantFrame = frame.Binary
			}
			mt, wire, err := Encode(Packet{Frame: ft, Type: pt, Data: got}, wantFrame == frame.Binary, maxBytes)
			if err != nil || mt != wantFrame || !bytes.Equal(wire, want.msgs[i]) {
				t.Fatalf("message %d %v %q read as %v/%v %q; re-encoded %v %q, %v",
					i, want.ops[i], want.msgs[i], ft, pt, got, mt, wire, err)
			}
		}
	})
}

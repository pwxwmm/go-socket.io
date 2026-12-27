package websocket

import (
	"bytes"
	"errors"
	"io"
	"net/url"
	"testing"
	"unicode/utf8"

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
// tooLarge is -1. The reading also stops at a close frame, at a truncated frame and at
// the first frame or text message that RFC 6455 makes the reader of the given role
// reject, so every message it returns is one a conforming reader must deliver.
type peerMessages struct {
	ops        []ws.OpCode
	msgs       [][]byte
	tooLarge   int
	tooLargeAt int
}

func readPeerMessages(data []byte, limit int, clientSide bool) peerMessages {
	m := peerMessages{tooLarge: -1}
	r := bytes.NewReader(data)
	var op ws.OpCode
	var msg []byte
	var total int64
	var fragmented bool
	for {
		h, err := ws.ReadHeader(r)
		control := h.OpCode.IsControl()
		if err != nil || h.Rsv != 0 || h.OpCode > ws.OpBinary && h.OpCode < ws.OpClose || h.OpCode > ws.OpPong ||
			h.Masked == clientSide || control && (!h.Fin || h.Length > 125) || h.OpCode == ws.OpClose ||
			!control && (h.OpCode == ws.OpContinuation) != fragmented {
			return m
		}
		if !control {
			if h.OpCode != ws.OpContinuation {
				op, msg, total = h.OpCode, nil, 0
			}
			if h.Length > int64(limit)-total { // as the implementation counts: no overflow
				m.tooLarge, m.tooLargeAt = len(m.msgs), len(data)-r.Len()
				return m
			}
			total += h.Length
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
		if msg, fragmented = append(msg, body...), !h.Fin; fragmented {
			continue
		}
		if op == ws.OpText && !utf8.Valid(msg) {
			return m
		}
		m.ops, m.msgs = append(m.ops, op), append(m.msgs, msg)
	}
}

// FuzzNextReader reads arbitrary bytes, as frames from a peer, through the NextReader of
// a connection, in both endpoint roles. Each packet it returns re-encodes to the data
// message that carried it, else the message is rejected. A message whose data exceeds
// the limit is rejected once the header that exceeds it has been read, before any of
// that frame's data: it is never buffered whole. A message that the reference reads
// and Decode accepts is delivered.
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
		{[]ws.Frame{text("4abcdefg")}, 8},                                                                                           // exactly the limit
		{[]ws.Frame{text("4abcdefgh")}, 8},                                                                                          // one byte over
		{[]ws.Frame{part(ws.OpText, false, "4a"), part(ws.OpContinuation, false, "bcd"), part(ws.OpContinuation, true, "efgh")}, 8}, // over across three fragments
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
	// One data byte, then a continuation that announces 2^63-1 more, so the sum exceeds int64, and sends one. Client role, then server role.
	f.Add([]byte("\x01\x014\x80\x7f\x7f\xff\xff\xff\xff\xff\xff\xffa"), uint16(62), true)
	f.Add([]byte("\x01\x81\x37\xfa\x21\x3d\x03\x80\xff\x7f\xff\xff\xff\xff\xff\xff\xff\x37\xfa\x21\x3da"), uint16(62), false)
	f.Fuzz(func(t *testing.T, data []byte, limit uint16, clientSide bool) {
		maxBytes := int(limit)%512 + 1
		src := &countingReader{r: bytes.NewReader(data)}
		c, err := newConn(sourceConn{src: src}, nil, clientSide, url.URL{}, nil, maxBytes, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		want := readPeerMessages(data, maxBytes, clientSide)
		frameOf := func(i int) frame.Type {
			if want.ops[i] == ws.OpBinary {
				return frame.Binary
			}
			return frame.String
		}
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
				if i < len(want.msgs) {
					if _, decodeErr := Decode(frameOf(i), want.msgs[i], maxBytes); decodeErr == nil {
						t.Fatalf("message %d %v %q rejected with %v; it is valid and decodes", i, want.ops[i], want.msgs[i], err)
					}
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
			wantFrame := frameOf(i)
			mt, wire, err := Encode(Packet{Frame: ft, Type: pt, Data: got}, wantFrame == frame.Binary, maxBytes)
			if err != nil || mt != wantFrame || !bytes.Equal(wire, want.msgs[i]) {
				t.Fatalf("message %d %v %q read as %v/%v %q; re-encoded %v %q, %v",
					i, want.ops[i], want.msgs[i], ft, pt, got, mt, wire, err)
			}
		}
	})
}

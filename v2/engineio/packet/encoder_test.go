package packet

import (
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
)

func TestEncoder(t *testing.T) {
	at := assert.New(t)

	for _, test := range tests {
		w := NewFakeConnWriter()
		encoder := NewEncoder(w)
		for _, p := range test.packets {
			fw, err := encoder.NextWriter(p.FType, p.PType)
			at.Nil(err)
			_, err = fw.Write(p.Data)
			at.Nil(err)
			err = fw.Close()
			at.Nil(err)
		}
		at.Equal(test.frames, w.Frames)
	}
}

func BenchmarkEncoder(b *testing.B) {
	encoder := NewEncoder(&FakeDiscardWriter{})

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		w, err := encoder.NextWriter(frame.String, MESSAGE)
		if err != nil {
			b.Error(err)
		}

		err = w.Close()
		if err != nil {
			b.Error(err)
		}

		w, err = encoder.NextWriter(frame.Binary, MESSAGE)
		if err != nil {
			b.Error(err)
		}

		err = w.Close()
		if err != nil {
			b.Error(err)
		}
	}
}

// brokenFrame fails to write and to close.
type brokenFrame struct{}

var errFrameWrite, errFrameClose = errors.New("write failed"), errors.New("close failed")

func (brokenFrame) NextWriter(frame.Type) (io.WriteCloser, error) { return brokenFrame{}, nil }
func (brokenFrame) Write([]byte) (int, error)                     { return 0, errFrameWrite }
func (brokenFrame) Close() error                                  { return errFrameClose }

// TestInstanceLoggerEncoder: the encoder, which has no instance, logs nothing. It returns both
// failures, so that its owner can log them. Not parallel: it sets slog.Default.
func TestInstanceLoggerEncoder(t *testing.T) {
	rec := logtest.NewRecorder()
	logtest.SetDefault(t, rec)
	_, err := NewEncoder(brokenFrame{}).NextWriter(frame.String, MESSAGE)
	assert.ErrorIs(t, err, errFrameWrite)
	assert.ErrorIs(t, err, errFrameClose)
	assert.Empty(t, rec.Find(""))
}

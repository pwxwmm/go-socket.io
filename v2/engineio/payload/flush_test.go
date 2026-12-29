package payload

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
)

// writeAsync writes one MESSAGE through NextWriter in its own goroutine and
// delivers the error of NextWriter, Write or Close.
func writeAsync(p *Payload, ft frame.Type, data string) <-chan error {
	res := make(chan error, 1)
	go func() {
		w, err := p.NextWriter(ft, packet.MESSAGE)
		if err == nil {
			_, err = w.Write([]byte(data))
		}
		if err == nil {
			err = w.Close()
		}
		res <- err
	}()
	return res
}

// waitWriters returns once n NextWriter calls wait for a FlushOut. The counter
// is raised just before the wait begins, so a short pause lets them block.
func waitWriters(t *testing.T, p *Payload, n int32) {
	t.Helper()
	require.Eventually(t, func() bool { return p.waiting.Load() >= n }, 5*time.Second, time.Millisecond)
	time.Sleep(20 * time.Millisecond)
}

func result(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a writer")
		return nil
	}
}

func records(body []byte) []string {
	got := strings.Split(string(body), string(separator))
	sort.Strings(got)
	return got
}

func TestFlushOutBatchesWaitingWriters(t *testing.T) {
	p := New(0, 0)
	var res []<-chan error
	for _, data := range []string{"a", "b", "c"} {
		res = append(res, writeAsync(p, frame.String, data))
	}
	res = append(res, writeAsync(p, frame.Binary, "\x01\x02\x03"))
	waitWriters(t, p, 4)

	var body bytes.Buffer
	require.NoError(t, p.FlushOut(&body))
	for _, ch := range res {
		assert.NoError(t, result(t, ch))
	}
	assert.Equal(t, []string{"4a", "4b", "4c", "bAQID"}, records(body.Bytes()))
}

func TestFlushOutHoldsPacketsThatExceedTheLimit(t *testing.T) {
	// "4aaaa" takes 5 wire bytes; two with a separator take 11.
	p := New(0, 11)
	var res []<-chan error
	for range 3 {
		res = append(res, writeAsync(p, frame.String, "aaaa"))
	}
	waitWriters(t, p, 3)

	var first, second bytes.Buffer
	require.NoError(t, p.FlushOut(&first))
	assert.Equal(t, []string{"4aaaa", "4aaaa"}, records(first.Bytes()))
	assert.LessOrEqual(t, first.Len(), 11)

	// The third writer stays blocked until a later FlushOut sends its packet.
	var open []<-chan error
	for _, ch := range res {
		select {
		case err := <-ch:
			assert.NoError(t, err)
		case <-time.After(100 * time.Millisecond):
			open = append(open, ch)
		}
	}
	require.Len(t, open, 1)

	require.NoError(t, p.FlushOut(&second))
	assert.Equal(t, "4aaaa", second.String())
	assert.NoError(t, result(t, open[0]))
}

func TestFlushOutDropsPacketLargerThanLimit(t *testing.T) {
	p := New(0, 4)
	var body bytes.Buffer
	flushed := make(chan error, 1)
	go func() { flushed <- p.FlushOut(&body) }()

	err := result(t, writeAsync(p, frame.String, "abcdef"))
	assert.ErrorIs(t, err, ErrTooLarge)

	// FlushOut kept waiting and still serves the next packet.
	require.NoError(t, result(t, writeAsync(p, frame.String, "x")))
	require.NoError(t, <-flushed)
	assert.Equal(t, "4x", body.String())
}

func TestWriterRejectsUnencodablePacket(t *testing.T) {
	p := New(0, 0)
	var body bytes.Buffer
	flushed := make(chan error, 1)
	go func() { flushed <- p.FlushOut(&body) }()

	for _, tc := range []struct {
		name string
		ft   frame.Type
		pt   packet.Type
		data string
	}{
		{"separator in text", frame.String, packet.MESSAGE, "a\x1eb"},
		{"invalid UTF-8", frame.String, packet.MESSAGE, "\xff"},
		{"binary PING", frame.Binary, packet.PING, "x"},
	} {
		w, err := p.NextWriter(tc.ft, tc.pt)
		require.NoError(t, err, tc.name)
		_, _ = w.Write([]byte(tc.data))
		assert.ErrorIs(t, w.Close(), ErrInvalidPayload, tc.name)
	}

	require.NoError(t, result(t, writeAsync(p, frame.String, "ok")))
	require.NoError(t, <-flushed)
	assert.Equal(t, "4ok", body.String())
}

type failingWriter struct{ err error }

func (w failingWriter) Write([]byte) (int, error) { return 0, w.err }

func TestFlushOutWriteErrorReachesEveryWriter(t *testing.T) {
	p := New(0, 0)
	boom := errors.New("boom")
	res := []<-chan error{writeAsync(p, frame.String, "a"), writeAsync(p, frame.String, "b")}
	waitWriters(t, p, 2)

	assert.ErrorIs(t, p.FlushOut(failingWriter{boom}), boom)
	for _, ch := range res {
		assert.ErrorIs(t, result(t, ch), boom)
	}
}

// heldWriter stands for a response whose bytes have reached the peer while its Write has
// not returned yet: Write stores the body, closes delivered and blocks until release.
type heldWriter struct {
	body               bytes.Buffer
	delivered, release chan struct{}
}

func (w *heldWriter) Write(b []byte) (int, error) {
	n, _ := w.body.Write(b)
	close(w.delivered)
	<-w.release
	return n, nil
}

// TestFlushOutAdmitsNextPollDuringWrite: a poll that arrives while an earlier poll still
// waits for a packet overlaps it and is refused; a poll that arrives once the body of the
// earlier poll has been handed to its writer is admitted and carries the next packet,
// although the earlier FlushOut has not returned. A client sends its next GET as soon as
// it has read the whole body, which can be before the server's write call returns.
func TestFlushOutAdmitsNextPollDuringWrite(t *testing.T) {
	p := New(0, 0)
	t.Cleanup(func() { _ = p.Close() })
	held := &heldWriter{delivered: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(held.release) })
	t.Cleanup(release) // a failed test leaves no FlushOut blocked in Write
	first := make(chan error, 1)
	go func() { first <- p.FlushOut(held) }()

	w, err := p.NextWriter(frame.String, packet.MESSAGE) // returns once the first poll waits
	require.NoError(t, err)
	overlapping := make(chan error, 1) // a regression would leave this poll waiting
	go func() { overlapping <- p.FlushOut(io.Discard) }()
	require.ErrorIs(t, result(t, overlapping), ErrOverlap, "a poll during the wait of another")
	_, _ = w.Write([]byte("a"))
	a := make(chan error, 1)
	go func() { a <- w.Close() }()
	<-held.delivered // the peer has the whole first body; its FlushOut is still in Write

	var next bytes.Buffer
	second := make(chan error, 1)
	go func() { second <- p.FlushOut(&next) }()
	b := writeAsync(p, frame.String, "b")
	require.NoError(t, result(t, second), "the next poll of a client that has read the body")
	require.NoError(t, result(t, b))
	assert.Equal(t, "4b", next.String())

	release()
	require.NoError(t, result(t, first))
	require.NoError(t, result(t, a))
	assert.Equal(t, "4a", held.body.String())
}

// TestFlushOutDeadlineFailsHeldWriters: when the write deadline passes after a waiting poll
// accepted a writer and before it writes the body, the poll and the writer return the
// deadline error, whether the writer has already queued its packet or not, and the payload
// closes, because the packet is lost. The poll waits for the writer without a deadline
// until it is woken, so the order does not depend on scheduling.
func TestFlushOutDeadlineFailsHeldWriters(t *testing.T) {
	for _, tc := range []struct {
		name   string
		queued bool
	}{{"packet queued", true}, {"writer open", false}} {
		t.Run(tc.name, func(t *testing.T) {
			p := New(0, 0)
			t.Cleanup(func() { _ = p.Close() })
			var body bytes.Buffer
			flushed := make(chan error, 1)
			go func() { flushed <- p.FlushOut(&body) }()
			w, err := p.NextWriter(frame.String, packet.MESSAGE) // returns once the poll waits
			require.NoError(t, err)
			_, _ = w.Write([]byte("a"))
			require.NoError(t, p.SetWriteDeadline(time.Now().Add(-time.Second)))

			closed := make(chan error, 1)
			var pollErr error
			if tc.queued {
				go func() { closed <- w.Close() }() // queues the packet, then wakes the poll
				pollErr = result(t, flushed)
			} else {
				w.(*packetWriter).f.wake <- struct{}{}
				pollErr = result(t, flushed)
				go func() { closed <- w.Close() }()
			}
			require.ErrorIs(t, result(t, closed), os.ErrDeadlineExceeded)
			require.ErrorIs(t, pollErr, os.ErrDeadlineExceeded)
			require.Zero(t, body.Len(), "a packet was sent after its deadline")

			read := make(chan error, 1)
			go func() { _, _, _, err := p.NextReader(); read <- err }()
			require.ErrorIs(t, result(t, read), os.ErrDeadlineExceeded, "the payload stayed open")
		})
	}
}

func TestFlushOutDeadlineAndClose(t *testing.T) {
	p := New(0, 0)
	require.NoError(t, p.SetWriteDeadline(time.Now().Add(20*time.Millisecond)))
	assert.EqualError(t, p.FlushOut(io.Discard), "write: timeout")

	p = New(0, 0)
	flushed := make(chan error, 1)
	go func() { flushed <- p.FlushOut(io.Discard) }()
	res := writeAsync(p, frame.String, "queued")
	assert.NoError(t, result(t, res)) // FlushOut took it

	p = New(0, 0)
	pending := writeAsync(p, frame.String, "x")
	waitWriters(t, p, 1)
	require.NoError(t, p.Close())
	assert.Equal(t, io.EOF, result(t, pending))
}

func TestFlushOutPausedWhileIdleWritesNoop(t *testing.T) {
	p := New(0, 0)
	var body bytes.Buffer
	flushed := make(chan error, 1)
	go func() { flushed <- p.FlushOut(&body) }()
	time.Sleep(20 * time.Millisecond)
	p.Pause()
	require.NoError(t, <-flushed)
	assert.Equal(t, "6", body.String())
}

func TestFlushOutPauseWaitsForAcceptedPacket(t *testing.T) {
	// A writer that holds a ticket is flushed before Pause returns.
	p := New(0, 0)
	w, err := func() (io.WriteCloser, error) {
		go func() { _ = p.FlushOut(io.Discard) }()
		return p.NextWriter(frame.String, packet.MESSAGE)
	}()
	require.NoError(t, err)

	paused := make(chan struct{})
	go func() { p.Pause(); close(paused) }()
	select {
	case <-paused:
		t.Fatal("Pause returned while a writer held a ticket")
	case <-time.After(50 * time.Millisecond):
	}
	_, _ = w.Write([]byte("m"))
	require.NoError(t, w.Close())
	waitClosed(t, paused, "Pause")
}

func TestFeedInDeliversBatchInOrder(t *testing.T) {
	p := New(0, 0)
	require.NoError(t, p.SetReadDeadline(time.Now().Add(5*time.Second)))
	fed := make(chan error, 1)
	go func() { fed <- p.FeedIn(strings.NewReader("4one\x1e2probe\x1ebAQI=\x1e6")) }()

	want := []struct {
		ft   frame.Type
		pt   packet.Type
		data string
	}{
		{frame.String, packet.MESSAGE, "one"},
		{frame.String, packet.PING, "probe"},
		{frame.Binary, packet.MESSAGE, "\x01\x02"},
		{frame.String, packet.NOOP, ""},
	}
	for i, w := range want {
		select {
		case err := <-fed:
			t.Fatalf("FeedIn returned %v before packet %d was consumed", err, i)
		default:
		}
		ft, pt, r, err := p.NextReader()
		require.NoError(t, err)
		b, err := io.ReadAll(r)
		require.NoError(t, err)
		assert.Equal(t, w.ft, ft)
		assert.Equal(t, w.pt, pt)
		assert.Equal(t, w.data, string(b))
		require.NoError(t, r.Close())
	}
	require.NoError(t, <-fed)
}

func TestFeedInTooLargeKeepsPayloadUsable(t *testing.T) {
	p := New(4, 0)
	err := p.FeedIn(strings.NewReader("4toolong"))
	assert.ErrorIs(t, err, ErrTooLarge)

	require.NoError(t, p.SetReadDeadline(time.Now().Add(5*time.Second)))
	fed := make(chan error, 1)
	go func() { fed <- p.FeedIn(strings.NewReader("4ok")) }()
	_, _, r, err := p.NextReader()
	require.NoError(t, err)
	require.NoError(t, r.Close())
	require.NoError(t, <-fed)
}

func TestFeedInMalformedFailsThePayload(t *testing.T) {
	for _, body := range []string{"", "4a\x1e", "b!!", "7x", "\x00:4a"} {
		p := New(0, 0)
		reading := make(chan error, 1)
		go func() {
			_, _, _, err := p.NextReader()
			reading <- err
		}()
		err := p.FeedIn(strings.NewReader(body))
		assert.ErrorIs(t, err, ErrInvalidPayload, "%q", body)
		assert.ErrorIs(t, <-reading, ErrInvalidPayload, "%q", body)
	}

	// A body that cannot be read fails the payload too.
	p := New(0, 0)
	boom := errors.New("boom")
	assert.ErrorIs(t, p.FeedIn(io.MultiReader(strings.NewReader("4a"), failingReader{boom})), boom)
	_, _, _, err := p.NextReader()
	assert.ErrorIs(t, err, boom)
}

type failingReader struct{ err error }

func (r failingReader) Read([]byte) (int, error) { return 0, r.err }

func TestFeedInDeadline(t *testing.T) {
	p := New(0, 0)
	require.NoError(t, p.SetReadDeadline(time.Now().Add(20*time.Millisecond)))
	assert.EqualError(t, p.FeedIn(strings.NewReader("4a")), "read: timeout")
	assert.False(t, p.ReadDeadline().IsZero())
}

func TestPayloadConcurrentWritersAndFeeds(t *testing.T) {
	p := New(0, 64)
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = result(t, writeAsync(p, frame.String, "payload"))
		}()
	}
	delivered := 0
	for delivered < 20 {
		var body bytes.Buffer
		require.NoError(t, p.FlushOut(&body))
		assert.LessOrEqual(t, body.Len(), 64)
		delivered += len(strings.Split(body.String(), string(separator)))
	}
	wg.Wait()
}

// TestFlushOutContextCancelled: a context that ends before the hand-over of the body fails
// the FlushOut and its writers and closes the payload; nothing is written.
func TestFlushOutContextCancelled(t *testing.T) {
	for _, held := range []bool{false, true} { // whether a writer holds a ticket
		p := New(0, 0)
		ctx, cancel := context.WithCancel(context.Background())
		var body bytes.Buffer
		flushed := make(chan error, 1)
		go func() { flushed <- p.FlushOutContext(ctx, &body) }()
		var w io.WriteCloser
		if held {
			var err error
			w, err = p.NextWriter(frame.String, packet.MESSAGE)
			require.NoError(t, err)
		}
		cancel()
		require.ErrorIs(t, result(t, flushed), errPollCancelled)
		if held {
			require.ErrorIs(t, w.Close(), errPollCancelled)
		}
		assert.True(t, p.Closed())
		assert.Empty(t, body.String())
	}
}

// TestFlushOutContextDeadline: a context whose deadline passes while no packet waits ends the
// FlushOut with a NOOP, and the payload goes on. A writer that holds a ticket is waited for.
func TestFlushOutContextDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := New(0, 0)
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		var body bytes.Buffer
		flushed := make(chan error, 1)
		go func() { flushed <- p.FlushOutContext(ctx, &body) }()
		w, err := p.NextWriter(frame.String, packet.MESSAGE)
		require.NoError(t, err)
		time.Sleep(time.Second) // the deadline passes
		require.NoError(t, w.Close())
		require.NoError(t, <-flushed)
		assert.Equal(t, "4", body.String())
	})

	p := New(0, 0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	var body bytes.Buffer
	require.NoError(t, p.FlushOutContext(ctx, &body))
	assert.Equal(t, "6", body.String())

	res := writeAsync(p, frame.String, "a")
	body.Reset()
	require.NoError(t, p.FlushOut(&body))
	require.NoError(t, result(t, res))
	assert.Equal(t, "4a", body.String())
}

// TestEndKeepsReceivedBody: a body received in full before the payload fails is read before
// the failure, and its FeedIn returns nil. Close, also after a failure, drops a body that the
// reader has not started, releases a reader that finishes its body and makes FeedIn return the
// error that ended the payload.
func TestEndKeepsReceivedBody(t *testing.T) {
	failure := errors.New("poll lost")
	for _, tc := range []struct {
		name        string
		fail, close bool
		fed         error
	}{{"fail", true, false, nil}, {"close", false, true, io.EOF}, {"fail and close", true, true, failure}} {
		for _, started := range []bool{false, true} { // whether the first packet is being read
			t.Run(fmt.Sprintf("%s/started %v", tc.name, started), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					p := New(0, 0)
					fed := make(chan error, 1)
					go func() { fed <- p.FeedIn(strings.NewReader("4a\x1e4b")) }()
					next := func() (string, error) {
						_, _, r, err := p.NextReader()
						if err != nil {
							return "", err
						}
						data, err := io.ReadAll(r)
						require.NoError(t, err)
						return string(data), r.Close()
					}
					want := []string{"a", "b"}
					if started {
						got, err := next()
						require.NoError(t, err)
						require.Equal(t, "a", got)
						want = want[1:]
					}
					synctest.Wait() // FeedIn waits for the reader

					if tc.fail {
						require.ErrorIs(t, p.Fail("write", failure), failure)
					}
					if tc.close {
						require.NoError(t, p.Close())
					} else {
						for _, data := range want {
							got, err := next()
							require.NoError(t, err)
							require.Equal(t, data, got)
						}
						_, err := next()
						require.ErrorIs(t, err, failure)
					}
					require.ErrorIs(t, <-fed, tc.fed)
				})
			})
		}
	}
}

// TestCloseReleasesReader: a reader that finishes the last packet of its body after Close does
// not wait for the FeedIn, which has returned.
func TestCloseReleasesReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := New(0, 0)
		require.NoError(t, p.SetReadDeadline(time.Now().Add(time.Minute)))
		fed := make(chan error, 1)
		go func() { fed <- p.FeedIn(strings.NewReader("4a")) }()
		_, _, r, err := p.NextReader()
		require.NoError(t, err)
		require.NoError(t, p.Close())
		require.ErrorIs(t, <-fed, io.EOF)
		start := time.Now()
		require.ErrorIs(t, r.Close(), io.EOF)
		require.Zero(t, time.Since(start))
	})
}

// TestCollectClosed: a payload that closed while a writer held a ticket sends nothing more,
// also when the packet was queued before the FlushOut noticed the close.
func TestCollectClosed(t *testing.T) {
	p := New(0, 0)
	p.queue.items = []*queued{{pkt: Packet{Type: packet.MESSAGE}, done: make(chan error, 1)}}
	require.NoError(t, p.Close())
	_, err := p.collect(context.Background(), &flush{wake: make(chan struct{}, 1)})
	require.ErrorIs(t, err, io.EOF)
}

// TestFlushOutContextCancelledUpgrading: during an upgrade a cancelled poll ends without
// failing the payload, unless it holds a message.
func TestFlushOutContextCancelledUpgrading(t *testing.T) {
	for _, tc := range []struct {
		name   string
		pt     packet.Type
		held   bool
		failed bool
	}{
		{"idle", 0, false, false},
		{"NOOP", packet.NOOP, true, false},
		{"message", packet.MESSAGE, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := New(0, 0)
			p.SetUpgrading(true)
			p.SetUpgrading(true)
			p.SetUpgrading(false) // the end of an earlier upgrade
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var body bytes.Buffer
			var out io.Writer = failingWriter{errors.New("broken pipe")}
			if tc.failed {
				out = &body // a write to a peer that has just gone can succeed
			}
			flushed := make(chan error, 1)
			go func() { flushed <- p.FlushOutContext(ctx, out) }()
			if tc.held {
				w, err := p.NextWriter(frame.String, tc.pt)
				require.NoError(t, err)
				cancel()
				err = w.Close()
				assert.Equal(t, tc.failed, errors.Is(err, errPollCancelled), err)
			}
			cancel()
			require.Error(t, result(t, flushed), "the peer has gone")
			assert.Empty(t, body.String())
			assert.Equal(t, tc.failed, p.Closed())
		})
	}
}

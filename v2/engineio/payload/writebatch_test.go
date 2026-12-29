package payload

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"runtime"
	"slices"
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

func messages(data ...string) []Packet {
	packets := make([]Packet, len(data))
	for i, d := range data {
		packets[i] = Packet{Frame: frame.String, Type: packet.MESSAGE, Data: []byte(d)}
	}
	return packets
}

type batchResult struct {
	n   int
	err error
}

// batchAsync calls WriteBatch in its own goroutine.
func batchAsync(p *Payload, take func() []Packet) <-chan batchResult {
	res := make(chan batchResult, 1)
	go func() {
		n, err := p.WriteBatch(take)
		res <- batchResult{n, err}
	}()
	return res
}

// TestWriteBatch: WriteBatch takes the packets only when a FlushOut waits, and they all go
// out in its body, in order, with those of another writer after them.
func TestWriteBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := New(0, 0)
		var queued []Packet
		var want []string
		res := batchAsync(p, func() []Packet { return queued })
		synctest.Wait()
		for i := range 100 { // while no FlushOut waits
			pkt := messages(fmt.Sprint(i))[0]
			record := fmt.Sprintf("4%d", i)
			if i%3 == 0 {
				pkt.Frame, pkt.Data, record = frame.Binary, []byte{1, 2, 3}, "bAQID"
			}
			queued, want = append(queued, pkt), append(want, record)
		}
		var body bytes.Buffer
		require.NoError(t, p.FlushOut(&body))
		require.Equal(t, batchResult{100, nil}, <-res)
		require.Equal(t, strings.Join(want, string(separator)), body.String())

		// Nothing taken: the FlushOut waits on for another writer.
		body.Reset()
		flushed := make(chan error, 1)
		go func() { flushed <- p.FlushOut(&body) }()
		require.Equal(t, batchResult{}, <-batchAsync(p, func() []Packet { return nil }))
		require.NoError(t, <-writeAsync(p, frame.String, "a"))
		require.NoError(t, <-flushed)
		require.Equal(t, "4a", body.String())
	})
}

// TestWriteBatchLimit: a batch over the write limit goes out in several bodies, in order and
// before the packet of a later writer. A packet that no body can carry stops the batch with
// the error of a single writer; the packets before it are written and the payload stays open.
func TestWriteBatchLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := New(0, 8) // "4aa", the separator and "4bb" take 7 bytes
		res := batchAsync(p, func() []Packet { return messages("aa", "bb", "cc", "dd", "ee") })
		synctest.Wait()
		var late <-chan error
		for i, want := range []string{"4aa\x1e4bb", "4cc\x1e4dd", "4ee\x1e4z"} {
			var body bytes.Buffer
			require.NoError(t, p.FlushOut(&body))
			require.Equal(t, want, body.String())
			if i == 0 {
				late = writeAsync(p, frame.String, "z")
			}
			synctest.Wait()
		}
		require.Equal(t, batchResult{5, nil}, <-res)
		require.NoError(t, <-late)

		for _, tc := range []struct {
			bad string
			err error
		}{{"too large", ErrTooLarge}, {"\x1e", ErrInvalidPayload}} {
			batch := messages("aa", tc.bad, "bb")
			var body bytes.Buffer
			flushed := make(chan error, 1)
			go func() { flushed <- p.FlushOut(&body) }()
			got := <-batchAsync(p, func() []Packet { return batch })
			require.NoError(t, <-flushed)
			require.Equal(t, 1, got.n)
			require.ErrorIs(t, got.err, tc.err)

			go func() { flushed <- p.FlushOut(&body) }()
			single := <-writeAsync(p, frame.String, tc.bad)
			require.Equal(t, single, got.err)
			require.Equal(t, batchResult{1, nil}, <-batchAsync(p, func() []Packet { return batch[got.n+1:] }))
			require.NoError(t, <-flushed)
			require.Equal(t, "4aa4bb", body.String(), "the packets around the rejected one")
		}
	})
}

// TestWriteBatchContiguous: the writers and the other batch that wait for the same FlushOut
// never come between the packets of a batch, also when the write limit splits it.
func TestWriteBatchContiguous(t *testing.T) {
	for _, limit := range []int{0, 7, 16} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := New(0, limit)
				var single []<-chan error
				var batches []<-chan batchResult
				for i := range 12 {
					if i%6 == 3 {
						batches = append(batches, batchAsync(p, func() []Packet { return messages("a", "b", "c", "d", "e") }))
					}
					single = append(single, writeAsync(p, frame.String, "z"))
				}
				synctest.Wait() // they all wait for a FlushOut
				var got []string
				for len(got) < 22 {
					var body bytes.Buffer
					require.NoError(t, p.FlushOut(&body))
					got = append(got, strings.Split(body.String(), string(separator))...)
					synctest.Wait()
				}
				for _, res := range batches {
					require.Equal(t, batchResult{5, nil}, <-res)
				}
				for _, err := range single {
					require.NoError(t, <-err)
				}
				require.Len(t, got, 22)
				require.Equal(t, 2, strings.Count(strings.Join(got, ""), "4a4b4c4d4e"), "%v", got)
			})
		})
	}
}

// TestWriteBatchPaused: a pause ends a batch that waits, before or after a part of it was
// written, with a Temporary error and the number of packets written. The others are not sent
// after Resume: they are the caller's again.
func TestWriteBatchPaused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := New(0, 5)
		res := batchAsync(p, func() []Packet { t.Error("take without a poll"); return nil })
		synctest.Wait()
		p.Pause()
		requirePaused(t, 0, <-res)
		p.Resume()

		res = batchAsync(p, func() []Packet { return messages("a", "b", "c", "d") })
		var body bytes.Buffer
		require.NoError(t, p.FlushOut(&body))
		p.Pause()
		requirePaused(t, 2, <-res)
		p.Resume()
		require.Equal(t, "4a\x1e4b", body.String())

		body.Reset()
		res = batchAsync(p, func() []Packet { return messages("x") })
		require.NoError(t, p.FlushOut(&body))
		require.Equal(t, batchResult{1, nil}, <-res)
		require.Equal(t, "4x", body.String())
	})
}

// TestWriteBatchResumed: packets that a FlushOut took after Resume, before the batch noticed
// the pause, are not reported as unwritten: the batch waits for the result of that FlushOut.
func TestWriteBatchResumed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := New(0, 5)
		res := batchAsync(p, func() []Packet { return messages("a", "b", "c", "d") })
		require.NoError(t, p.FlushOut(io.Discard))
		synctest.Wait() // the batch waits for the result of "c"

		p.queue.mu.Lock() // the batch cannot withdraw its packets yet
		p.Pause()
		p.Resume()
		taken := p.queue.items
		p.queue.items = nil
		p.queue.mu.Unlock()
		synctest.Wait()
		require.Empty(t, res)
		boom := errors.New("boom")
		taken[0].done <- boom
		require.Equal(t, batchResult{2, boom}, <-res)
	})
}

func requirePaused(t *testing.T, n int, got batchResult) {
	t.Helper()
	var temporary Error
	require.ErrorAs(t, got.err, &temporary)
	require.True(t, temporary.Temporary())
	require.Equal(t, n, got.n)
}

// TestWriteBatchFailurePartial: a failure after a part of a batch was written reports that
// part and the error of a single writer.
func TestWriteBatchFailurePartial(t *testing.T) {
	boom := errors.New("boom")
	for name, end := range map[string]func(*Payload) error{
		"close":        func(p *Payload) error { _ = p.Close(); return io.EOF },
		"failed write": func(p *Payload) error { _ = p.FlushOut(failingWriter{boom}); return boom },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := New(0, 5)
				res := batchAsync(p, func() []Packet { return messages("a", "b", "c", "d", "e") })
				require.NoError(t, p.FlushOut(io.Discard))
				synctest.Wait()
				want := end(p)
				got := <-res
				require.Equal(t, 2, got.n)
				require.ErrorIs(t, got.err, want)
				require.True(t, p.Closed())
			})
		})
	}
}

// TestWriteBatchTakesOnce: WriteBatch calls take once, however the batch ends, and not at all
// when no FlushOut accepts it.
func TestWriteBatchTakesOnce(t *testing.T) {
	flush := func(p *Payload) { _ = p.FlushOut(io.Discard) }
	for _, tc := range []struct {
		name  string
		batch []Packet
		run   func(p *Payload)
		want  int
	}{
		{"one body", messages("a", "b"), flush, 1},
		{"three bodies", messages("a", "b", "c", "d", "e"), func(p *Payload) { flush(p); flush(p); flush(p) }, 1},
		{"nothing taken", nil, func(p *Payload) { go flush(p) }, 1},
		{"invalid", messages("\x1e"), func(p *Payload) { go flush(p) }, 1},
		{"paused after a body", messages("a", "b", "c"), func(p *Payload) { flush(p); p.Pause() }, 1},
		{"closed after a body", messages("a", "b", "c"), func(p *Payload) { flush(p); _ = p.Close() }, 1},
		{"failed write", messages("a"), func(p *Payload) { _ = p.FlushOut(failingWriter{io.ErrClosedPipe}) }, 1},
		{"paused before", messages("a"), (*Payload).Pause, 0},
		{"closed before", messages("a"), func(p *Payload) { _ = p.Close() }, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := New(0, 5) // two packets in a body
				defer func() { _ = p.Close() }()
				takes := 0
				res := batchAsync(p, func() []Packet { takes++; return tc.batch })
				synctest.Wait()
				tc.run(p)
				<-res
				require.Equal(t, tc.want, takes)
			})
		})
	}
}

// TestWriteBatchTakePanics: a take that panics or ends its goroutine gives the poll back, which
// goes on to serve other writers. The panic reaches the caller, and WriteBatch does not return.
func TestWriteBatchTakePanics(t *testing.T) {
	for name, tc := range map[string]struct {
		end  func()
		want any // what the caller of WriteBatch recovers
	}{"panic": {func() { panic("boom") }, "boom"}, "goexit": {runtime.Goexit, nil}} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := New(0, 0)
				defer func() { _ = p.Close() }()
				var body bytes.Buffer
				flushed := make(chan error, 1)
				go func() { flushed <- p.FlushOut(&body) }()
				recovered := make(chan any, 1)
				go func() {
					defer func() { recovered <- recover() }()
					_, _ = p.WriteBatch(func() []Packet { tc.end(); return nil })
					recovered <- "WriteBatch returned"
				}()
				require.Equal(t, tc.want, <-recovered)
				written := writeAsync(p, frame.String, "a")
				synctest.Wait()
				require.Equal(t, "4a", body.String())
				require.NoError(t, <-written)
				require.NoError(t, <-flushed)
			})
		})
	}
}

// TestWriteBatchReleasesData: once WriteBatch has returned, no packet of it stays queued, also
// when a FlushOut has taken the first ones, and it does not return while a FlushOut encodes.
func TestWriteBatchReleasesData(t *testing.T) {
	boom := errors.New("boom")
	for name, end := range map[string]func(*Payload) error{
		"close": func(p *Payload) error { _ = p.Close(); return io.EOF },
		"fail":  func(p *Payload) error { return p.Fail("write", boom) },
	} {
		for _, tc := range []struct{ size, taken int }{{1, 0}, {1, 1}, {5, 0}, {5, 2}} {
			t.Run(fmt.Sprintf("%s/%d of %d taken", name, tc.taken, tc.size), func(t *testing.T) {
				p := New(0, 0)
				f := &flush{wake: make(chan struct{}, 1)}
				res := batchAsync(p, func() []Packet { return messages("a", "b", "c", "d", "e")[:tc.size] })
				p.writerChan <- f // a FlushOut hands over its ticket
				p.addTicket(f)
				<-f.wake

				p.queue.mu.Lock() // held by a FlushOut that encodes its body
				want := end(p)
				select {
				case got := <-res:
					p.queue.mu.Unlock()
					t.Fatalf("returned %v while the packets were read", got)
				case <-time.After(20 * time.Millisecond):
				}
				p.queue.items = p.queue.items[tc.taken:]
				p.queue.mu.Unlock()

				require.Equal(t, batchResult{0, want}, <-res)
				p.queue.mu.Lock()
				defer p.queue.mu.Unlock()
				require.Empty(t, p.queue.items)
			})
		}
	}
}

// TestWriteBatchDataReused ends the payload at a random moment while a batch is flushed. The
// caller overwrites the data as soon as WriteBatch returns; the bytes of no body change, and
// the race detector sees no read of them.
func TestWriteBatchDataReused(t *testing.T) {
	ends := map[string]func(p *Payload, cancel func()){
		"close":   func(p *Payload, _ func()) { _ = p.Close() },
		"fail":    func(p *Payload, _ func()) { _ = p.Fail("write", errors.New("boom")) },
		"context": func(_ *Payload, cancel func()) { cancel() },
		"timeout": func(*Payload, func()) {}, // the write deadline passes
		"pause":   func(p *Payload, _ func()) { p.Pause() },
	}
	const size = 64 << 10
	for name, end := range ends {
		for _, limit := range []int{0, size + 1, 2*size + 3} { // all packets, one or two in a body
			for _, count := range []int{1, 4} {
				t.Run(fmt.Sprintf("%s/limit %d/%d packets", name, limit, count), func(t *testing.T) {
					for range 25 {
						p := New(0, limit)
						ctx, cancel := context.WithCancel(t.Context())
						after := time.Duration(rand.IntN(800)) * time.Microsecond // the FlushOut encodes then
						taken := make(chan struct{})
						data := bytes.Repeat([]byte("a"), size)
						var bodies bytes.Buffer
						flushed := make(chan struct{})
						go func() {
							defer close(flushed)
							for p.FlushOutContext(ctx, &bodies) == nil && !p.Closed() {
								if bytes.HasSuffix(bodies.Bytes(), noopBody) {
									return // paused: each further call returns at once
								}
							}
						}()
						var ending sync.WaitGroup
						ending.Go(func() {
							<-taken
							for start := time.Now(); time.Since(start) < after; { // a sleep is too long
								runtime.Gosched()
							}
							end(p, cancel)
						})
						_, _ = p.WriteBatch(func() []Packet {
							if name == "timeout" {
								_ = p.SetWriteDeadline(time.Now().Add(after))
							}
							close(taken)
							return slices.Repeat([]Packet{{Frame: frame.String, Type: packet.MESSAGE, Data: data}}, count)
						})
						for i := range data {
							data[i] = 'X'
						}
						ending.Wait()
						_ = p.Close()
						<-flushed
						cancel()
						require.False(t, bytes.ContainsRune(bodies.Bytes(), 'X'), "a body has bytes of after WriteBatch")
					}
				})
			}
		}
	}
}

// TestWriteBatchRandom writes batches of random length while the payload is flushed, with a
// random limit, and paused and resumed at random moments. The caller hands the packets that
// were not written over again; every packet arrives once and in order.
func TestWriteBatchRandom(t *testing.T) {
	const total = 400
	for range 20 {
		seed := rand.Uint64()
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rnd := rand.New(rand.NewPCG(seed, 0))
			p := New(0, []int{0, 10, 60}[rnd.IntN(3)])
			stop := make(chan struct{})
			var pausing sync.WaitGroup
			pauses := rand.New(rand.NewPCG(seed, 1))
			pausing.Go(func() {
				for {
					select {
					case <-stop:
						return
					case <-time.After(time.Duration(pauses.IntN(200)) * time.Microsecond):
						p.Pause()
						if pauses.IntN(2) == 0 {
							time.Sleep(time.Duration(pauses.IntN(100)) * time.Microsecond)
						}
						p.Resume()
					}
				}
			})
			var got []string
			read := make(chan struct{})
			go func() {
				defer close(read)
				for {
					var body bytes.Buffer
					if p.FlushOut(&body) != nil {
						return
					}
					if body.String() == "6" { // the NOOP of a pause
						time.Sleep(10 * time.Microsecond)
						continue
					}
					got = append(got, strings.Split(body.String(), string(separator))...)
				}
			}()

			var want []string
			for next := 0; next < total; {
				var batch []Packet
				for range rnd.IntN(12) {
					batch = append(batch, messages(fmt.Sprint(next))...)
					want = append(want, fmt.Sprintf("4%d", next))
					next++
				}
				for {
					n, err := p.WriteBatch(func() []Packet { return batch })
					batch = batch[n:]
					if err == nil {
						assert.Empty(t, batch)
						break
					}
					var temporary Error
					require.ErrorAs(t, err, &temporary)
					require.True(t, temporary.Temporary(), "%v", err)
					time.Sleep(10 * time.Microsecond)
				}
			}
			close(stop)
			pausing.Wait()
			require.NoError(t, p.Close())
			<-read
			require.Equal(t, want, got)
		})
	}
}

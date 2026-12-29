package socketio_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	sio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

const (
	atOnce   = 100 * time.Millisecond // the bound of ROADMAP 2.2 for "at once"
	settling = 100 * time.Millisecond // the delay of the settled reading of ROADMAP 2.3
)

// fakeAdapter counts its Close calls. The other methods of the embedded nil Adapter panic:
// a server without sockets calls none.
type fakeAdapter struct {
	sio.Adapter
	closes   atomic.Int32
	closeErr error
}

func (a *fakeAdapter) Close() error {
	a.closes.Add(1)
	return a.closeErr
}

// fakeFactory is an AdapterFactory that runs hold in each call and returns its error or a
// new fakeAdapter.
type fakeFactory struct {
	hold     func(ctx context.Context, call int) error
	closeErr error

	calls    atomic.Int32
	contexts chan context.Context // one per call, sent before hold

	mu       sync.Mutex
	made     []*fakeAdapter
	returned time.Time // of the last return
}

func newFakeFactory(hold func(ctx context.Context, call int) error) *fakeFactory {
	return &fakeFactory{hold: hold, contexts: make(chan context.Context, 64)}
}

func (f *fakeFactory) build(ctx context.Context, _ *sio.Namespace) (sio.Adapter, error) {
	call := int(f.calls.Add(1))
	f.contexts <- ctx
	err := f.hold(ctx, call)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.returned = time.Now()
	if err != nil {
		return nil, err
	}
	a := &fakeAdapter{closeErr: f.closeErr}
	f.made = append(f.made, a)
	return a, nil
}

// closes returns the Close count of each adapter the factory returned.
func (f *fakeFactory) closes() []int32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	counts := make([]int32, len(f.made))
	for i, a := range f.made {
		counts[i] = a.closes.Load()
	}
	return counts
}

func (f *fakeFactory) lastReturn() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.returned
}

// settled takes the settled reading: adapters were returned, each closed exactly once.
// ended is the time of the last return of Close or Shutdown.
func (f *fakeFactory) settled(t *testing.T, ended time.Time, adapters int) {
	t.Helper()
	synctest.Wait()
	last := f.lastReturn()
	if last.Before(ended) {
		last = ended
	}
	time.Sleep(time.Until(last.Add(settling)))
	counts := f.closes()
	require.Len(t, counts, adapters)
	for _, n := range counts {
		require.EqualValues(t, 1, n, "Close calls of an adapter")
	}
}

func immediate(context.Context, int) error { return nil }

func newServer(t *testing.T, f *fakeFactory) *sio.Server {
	t.Helper()
	srv, err := sio.NewServer(sio.Options{Adapter: f.build})
	require.NoError(t, err)
	t.Cleanup(func() { _ = srv.Close() })
	return srv
}

type outcome struct {
	nsp *sio.Namespace
	err error
	at  time.Time
}

// call runs Server.Namespace on its own goroutine.
func call(ctx context.Context, srv *sio.Server, name string) <-chan outcome {
	out := make(chan outcome, 1)
	go func() {
		n, err := srv.Namespace(ctx, name)
		out <- outcome{n, err, time.Now()}
	}()
	return out
}

// quickly requires that do returns at once.
func quickly(t *testing.T, do func()) {
	t.Helper()
	began := time.Now()
	do()
	require.Less(t, time.Since(began), atOnce)
}

// TestNamespaceReadiness checks the rules of ROADMAP 2.2, Readiness, with the subtests of
// ROADMAP 2.3. R3, R7 and R9 are not here: they need a connected client, and stage S4 adds
// them. Each subtest runs in a synctest bubble, so its times are exact and it fails when a
// goroutine of the server remains.
func TestNamespaceReadiness(t *testing.T) {
	bg := context.Background()
	run := func(t *testing.T, name string, f func(t *testing.T)) {
		t.Run(name, func(t *testing.T) { synctest.Test(t, f) })
	}

	t.Run("R1", func(t *testing.T) {
		for _, fails := range []bool{false, true} {
			run(t, fmt.Sprintf("factoryError=%v", fails), func(t *testing.T) {
				f := newFakeFactory(func(ctx context.Context, _ int) error {
					<-ctx.Done()
					if fails {
						return ctx.Err()
					}
					return nil
				})
				srv := newServer(t, f)
				c := call(bg, srv, "/a")
				<-f.contexts
				quickly(t, func() { require.NoError(t, srv.Close()) })
				ended := time.Now()
				got := <-c
				require.Nil(t, got.nsp)
				require.ErrorIs(t, got.err, sio.ErrNamespaceClosed)
				require.ErrorContains(t, got.err, `"/a"`)
				if fails {
					require.ErrorIs(t, got.err, context.Canceled)
					f.settled(t, ended, 0)
					return
				}
				require.Equal(t, []int32{1}, f.closes())
				f.settled(t, ended, 1)
			})
		}
	})

	t.Run("R2", func(t *testing.T) {
		ends := []struct {
			name     string
			deadline time.Duration // of Shutdown; zero is Close
		}{{"Shutdown1s", time.Second}, {"Shutdown20ms", 20 * time.Millisecond}, {"Close", 0}}
		for _, waits := range []bool{true, false} {
			for _, end := range ends {
				run(t, fmt.Sprintf("callerWaits=%v,%s", waits, end.name), func(t *testing.T) {
					f := newFakeFactory(func(ctx context.Context, _ int) error {
						<-ctx.Done()
						time.Sleep(300 * time.Millisecond)
						return nil
					})
					srv := newServer(t, f)
					ctx, cancel := context.WithCancel(bg)
					defer cancel()
					callers := []<-chan outcome{call(ctx, srv, "/a"), call(ctx, srv, "/a")}
					<-f.contexts
					synctest.Wait()
					if !waits {
						cancel()
						quickly(t, func() {
							for _, c := range callers {
								require.ErrorIs(t, (<-c).err, context.Canceled)
							}
						})
					}

					began := time.Now()
					var err error
					if end.deadline == 0 {
						err = srv.Close()
					} else {
						sctx, stop := context.WithTimeout(bg, end.deadline)
						err = srv.Shutdown(sctx)
						stop()
					}
					ended := time.Now()

					if end.deadline == time.Second {
						require.NoError(t, err)
						require.False(t, f.lastReturn().IsZero(), "Shutdown returned before the factory")
						require.Equal(t, []int32{1}, f.closes())
					} else {
						require.Empty(t, f.closes(), "the end of the server waited for the factory")
						if end.deadline == 0 {
							require.NoError(t, err)
							require.Less(t, ended.Sub(began), atOnce)
						} else {
							require.ErrorIs(t, err, context.DeadlineExceeded)
							require.Equal(t, end.deadline, ended.Sub(began))
						}
						time.Sleep(time.Until(began.Add(atOnce)))
						require.Empty(t, f.closes())
					}
					if waits {
						for _, c := range callers {
							got := <-c
							require.ErrorIs(t, got.err, sio.ErrNamespaceClosed)
							require.False(t, got.at.Before(f.lastReturn()), "the call returned before the factory")
							require.Equal(t, []int32{1}, f.closes())
						}
					}
					time.Sleep(time.Until(began.Add(300 * time.Millisecond)))
					f.settled(t, ended, 1)
					require.EqualValues(t, 1, f.calls.Load())
				})
			}
		}
	})

	run(t, "R4", func(t *testing.T) {
		boom := errors.New("boom")
		f := newFakeFactory(func(_ context.Context, call int) error {
			if call == 1 {
				return boom
			}
			return nil
		})
		srv := newServer(t, f)
		n, err := srv.Namespace(bg, "/x")
		require.Nil(t, n)
		require.ErrorIs(t, err, boom)
		require.NotErrorIs(t, err, sio.ErrNamespaceClosed)
		require.ErrorContains(t, err, `"/x"`)
		n, err = srv.Namespace(bg, "/x")
		require.NoError(t, err)
		require.Equal(t, "/x", n.Name())
		require.EqualValues(t, 2, f.calls.Load())
		require.NoError(t, srv.Close())
		f.settled(t, time.Now(), 1)
	})

	// A factory that calls runtime.Goexit, as t.FailNow does, does not return.
	run(t, "FactoryEndsItsGoroutine", func(t *testing.T) {
		f := newFakeFactory(func(ctx context.Context, call int) error {
			switch call {
			case 1:
				time.Sleep(time.Second)
				runtime.Goexit()
			case 3:
				<-ctx.Done()
				runtime.Goexit()
			}
			return nil
		})
		srv := newServer(t, f)
		for _, c := range []<-chan outcome{call(bg, srv, "/a"), call(bg, srv, "/a")} {
			got := <-c
			require.ErrorContains(t, got.err, `"/a"`)
			require.NotErrorIs(t, got.err, sio.ErrNamespaceClosed)
		}
		_, err := srv.Namespace(bg, "/a")
		require.NoError(t, err)
		require.EqualValues(t, 2, f.calls.Load())

		late := call(bg, srv, "/late")
		synctest.Wait()
		quickly(t, func() { require.NoError(t, srv.Shutdown(bg)) })
		got := <-late
		require.ErrorIs(t, got.err, sio.ErrNamespaceClosed)
		require.ErrorContains(t, got.err, `"/late"`)
		f.settled(t, time.Now(), 1)
	})

	run(t, "R5", func(t *testing.T) {
		release := make(chan struct{})
		f := newFakeFactory(func(_ context.Context, call int) error {
			if call == 2 {
				<-release
			}
			return nil
		})
		srv := newServer(t, f)
		done, cancel := context.WithCancel(bg)
		cancel()

		want, err := srv.Namespace(bg, "/")
		require.NoError(t, err)
		<-f.contexts
		for range 100 { // a select that weighs ctx against the namespace picks at random
			n, err := srv.Namespace(done, "/")
			require.NoError(t, err)
			require.Same(t, want, n)
		}
		_, err = srv.Namespace(done, "/b")
		require.ErrorIs(t, err, context.Canceled)
		synctest.Wait()
		require.EqualValues(t, 1, f.calls.Load())

		first := call(bg, srv, "/b")
		created := <-f.contexts
		quickly(t, func() {
			_, err := srv.Namespace(done, "/b")
			require.ErrorIs(t, err, context.Canceled)
		})
		require.NoError(t, created.Err())
		later := call(bg, srv, "/b")
		synctest.Wait()
		close(release)
		a, b := <-first, <-later
		require.NoError(t, a.err)
		require.NoError(t, b.err)
		require.Same(t, a.nsp, b.nsp)
		require.EqualValues(t, 2, f.calls.Load())
		require.NoError(t, srv.Close())
		f.settled(t, time.Now(), 2)
	})

	run(t, "R6", func(t *testing.T) {
		f := newFakeFactory(func(context.Context, int) error {
			time.Sleep(100 * time.Millisecond)
			return nil
		})
		srv := newServer(t, f)
		callers := make([]<-chan outcome, 8)
		for i := range callers {
			callers[i] = call(bg, srv, "/a")
		}
		first := <-callers[0]
		require.NoError(t, first.err)
		require.NotNil(t, first.nsp)
		for _, c := range callers[1:] {
			got := <-c
			require.NoError(t, got.err)
			require.Same(t, first.nsp, got.nsp)
		}
		require.EqualValues(t, 1, f.calls.Load())
		require.Equal(t, []int32{0}, f.closes())
		require.NoError(t, srv.Close())
		f.settled(t, time.Now(), 1)
	})

	run(t, "R8", func(t *testing.T) {
		release := make(chan struct{})
		f := newFakeFactory(func(context.Context, int) error { <-release; return nil })
		srv := newServer(t, f)
		canceled, cancel := context.WithCancel(bg)
		expired, stop := context.WithTimeout(bg, time.Second)
		defer stop()
		first := call(canceled, srv, "/a")
		created := <-f.contexts
		second := call(expired, srv, "/a")
		synctest.Wait()
		quickly(t, func() {
			cancel()
			require.ErrorIs(t, (<-first).err, context.Canceled)
		})
		got := <-second
		require.ErrorIs(t, got.err, context.DeadlineExceeded)
		deadline, _ := expired.Deadline()
		require.Less(t, got.at.Sub(deadline), atOnce)
		require.NoError(t, created.Err())

		close(release)
		synctest.Wait()
		n, err := srv.Namespace(bg, "/a")
		require.NoError(t, err)
		require.Equal(t, "/a", n.Name())
		require.EqualValues(t, 1, f.calls.Load())
		require.Equal(t, []int32{0}, f.closes())
		require.NoError(t, srv.Close())
		f.settled(t, time.Now(), 1)
	})

	// Without a factory in progress there is nothing that an ended ctx could cut short. The
	// repetitions catch a result that depends on the order of two goroutines.
	run(t, "ShutdownWithEndedContext", func(t *testing.T) {
		ended, cancel := context.WithCancel(bg)
		cancel()
		boom := errors.New("boom")
		for range 200 {
			require.NoError(t, newServer(t, newFakeFactory(immediate)).Shutdown(ended))

			f := newFakeFactory(immediate)
			f.closeErr = boom
			srv := newServer(t, f)
			_, err := srv.Namespace(bg, "/a")
			require.NoError(t, err)
			for range 3 {
				err := srv.Shutdown(ended)
				require.ErrorIs(t, err, boom)
				require.NotErrorIs(t, err, context.Canceled)
			}

			// The last creation has ended when its caller returns.
			f = newFakeFactory(func(ctx context.Context, _ int) error { <-ctx.Done(); return nil })
			srv = newServer(t, f)
			late := call(bg, srv, "/late")
			synctest.Wait()
			require.NoError(t, srv.Close())
			require.ErrorIs(t, (<-late).err, sio.ErrNamespaceClosed)
			require.NoError(t, srv.Shutdown(ended))
		}
	})

	// Step (1) of the order, without the sockets that R3 needs.
	run(t, "Closed", func(t *testing.T) {
		release := make(chan struct{})
		f := newFakeFactory(func(_ context.Context, call int) error {
			if call == 2 {
				<-release
			}
			return nil
		})
		srv := newServer(t, f)
		_, err := srv.Namespace(bg, "/")
		require.NoError(t, err)
		held := call(bg, srv, "/held")
		synctest.Wait()
		ended := make(chan error, 1)
		go func() { ended <- srv.Shutdown(bg) }()
		synctest.Wait()

		done, cancel := context.WithCancel(bg)
		cancel()
		check := func() {
			for _, name := range []string{"/", "/new", "/held"} {
				quickly(t, func() {
					_, err := srv.Namespace(bg, name)
					require.ErrorIs(t, err, sio.ErrNamespaceClosed, name)
					_, err = srv.Namespace(done, name)
					require.ErrorIs(t, err, sio.ErrNamespaceClosed, name)
					require.ErrorIs(t, err, context.Canceled, name)
				})
			}
			require.EqualValues(t, 2, f.calls.Load())
		}
		check()
		require.Equal(t, []int32{0}, f.closes(), "an adapter was closed while Shutdown waits")
		require.NoError(t, srv.Close())
		check()
		close(release)
		require.ErrorIs(t, (<-held).err, sio.ErrNamespaceClosed)
		require.NoError(t, <-ended)
		f.settled(t, time.Now(), 2)
	})

	// The caller's ctx ends after the shutdown began, while the factory is still held.
	run(t, "ContextEndsAfterShutdown", func(t *testing.T) {
		ctx, cancel := context.WithCancel(bg)
		f := newFakeFactory(func(factory context.Context, _ int) error {
			<-factory.Done()
			cancel()
			time.Sleep(300 * time.Millisecond)
			return nil
		})
		srv := newServer(t, f)
		c := call(ctx, srv, "/a")
		<-f.contexts
		synctest.Wait()
		require.NoError(t, srv.Close())
		quickly(t, func() {
			got := <-c
			require.ErrorIs(t, got.err, sio.ErrNamespaceClosed)
			require.ErrorIs(t, got.err, context.Canceled)
		})
		time.Sleep(300 * time.Millisecond)
		f.settled(t, time.Now(), 1)
	})

	// The caller finds both its ctx ended and the creation failed by the shutdown, and may
	// see either first.
	run(t, "ContextEndsWithShutdown", func(t *testing.T) {
		for range 64 {
			f := newFakeFactory(func(ctx context.Context, _ int) error { <-ctx.Done(); return nil })
			srv := newServer(t, f)
			inner, cancel := context.WithCancel(bg)
			ctx := &lateContext{Context: inner, end: func() {
				<-f.contexts
				require.NoError(t, srv.Shutdown(bg)) // returns once the creation has failed
				cancel()
			}}
			_, err := srv.Namespace(ctx, "/a")
			require.ErrorIs(t, err, sio.ErrNamespaceClosed)
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, []int32{1}, f.closes())
		}
	})
}

// lateContext runs end when Done is first called, that is when a call starts to wait.
type lateContext struct {
	context.Context
	once sync.Once
	end  func()
}

func (c *lateContext) Done() <-chan struct{} {
	c.once.Do(c.end)
	return c.Context.Done()
}

// TestNamespaceShutdownRace ends a server while namespaces are being created: every call
// gets a namespace or ErrNamespaceClosed, and each adapter is closed exactly once, by
// Shutdown and Close together or by its own creation.
func TestNamespaceShutdownRace(t *testing.T) {
	for range 300 {
		f := newFakeFactory(func(context.Context, int) error {
			time.Sleep(rand.N(50 * time.Microsecond))
			return nil
		})
		srv := newServer(t, f)
		var wg sync.WaitGroup
		for i := range 16 {
			wg.Go(func() {
				name := fmt.Sprintf("/%d", i%8)
				time.Sleep(rand.N(50 * time.Microsecond))
				if n, err := srv.Namespace(context.Background(), name); err != nil {
					if !errors.Is(err, sio.ErrNamespaceClosed) {
						t.Errorf("%s: %v", name, err)
					}
				} else if n.Name() != name {
					t.Errorf("%s: got namespace %q", name, n.Name())
				}
			})
		}
		for _, end := range []func() error{srv.Close, func() error { return srv.Shutdown(context.Background()) }} {
			wg.Go(func() {
				time.Sleep(rand.N(50 * time.Microsecond))
				if err := end(); err != nil {
					t.Errorf("end of the server: %v", err)
				}
			})
		}
		wg.Wait()
		require.NoError(t, srv.Shutdown(context.Background()))
		for _, n := range f.closes() {
			require.EqualValues(t, 1, n, "Close calls of an adapter")
		}
	}
}

// TestServerEndReportsAdapterErrors checks that Shutdown and Close return the errors of
// Adapter.Close, each call again, and close no adapter twice.
func TestServerEndReportsAdapterErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		boom := errors.New("boom")
		f := newFakeFactory(func(ctx context.Context, call int) error {
			if call == 2 {
				<-ctx.Done()
			}
			return nil
		})
		f.closeErr = boom
		srv := newServer(t, f)
		_, err := srv.Namespace(context.Background(), "/registered")
		require.NoError(t, err)
		late := call(context.Background(), srv, "/late")
		synctest.Wait()
		for _, end := range []func() error{
			func() error { return srv.Shutdown(context.Background()) }, srv.Close,
			func() error { return srv.Shutdown(context.Background()) },
		} {
			err := end()
			require.ErrorIs(t, err, boom)
			require.ErrorContains(t, err, `"/registered"`)
			require.ErrorContains(t, err, `"/late"`)
		}
		require.ErrorIs(t, (<-late).err, sio.ErrNamespaceClosed)
		require.Equal(t, []int32{1, 1}, f.closes())
	})
}

// TestNamespaceFactory checks what the factory gets and may return, the default factory
// and the names of a namespace.
func TestNamespaceFactory(t *testing.T) {
	ctx := context.Background()
	t.Run("default", func(t *testing.T) {
		srv, err := sio.NewServer(sio.Options{})
		require.NoError(t, err)
		root, err := srv.Namespace(ctx, "")
		require.NoError(t, err)
		require.Equal(t, "/", root.Name())
		chat, err := srv.Namespace(ctx, "chat")
		require.NoError(t, err)
		same, err := srv.Namespace(ctx, "/chat")
		require.NoError(t, err)
		require.Same(t, chat, same)
		require.NoError(t, srv.Shutdown(ctx))
	})
	t.Run("local sockets", func(t *testing.T) {
		var local sio.LocalSockets
		srv, err := sio.NewServer(sio.Options{Adapter: func(_ context.Context, n *sio.Namespace) (sio.Adapter, error) {
			local = n.LocalSockets()
			return &fakeAdapter{}, nil
		}})
		require.NoError(t, err)
		n, err := srv.Namespace(ctx, "/")
		require.NoError(t, err)
		require.NotNil(t, local)
		require.Equal(t, local, n.LocalSockets())
		require.ErrorIs(t, local.Deliver(ctx, "id", parser.Packet{}), sio.ErrSocketClosed)
		_, ok := local.Snapshot("id")
		require.False(t, ok)
		require.NoError(t, srv.Close())
	})
	t.Run("no adapter", func(t *testing.T) {
		srv, err := sio.NewServer(sio.Options{Adapter: func(context.Context, *sio.Namespace) (sio.Adapter, error) {
			return nil, nil
		}})
		require.NoError(t, err)
		n, err := srv.Namespace(ctx, "/a")
		require.Nil(t, n)
		require.ErrorContains(t, err, `"/a"`)
		require.NoError(t, srv.Shutdown(ctx))
	})
}

// TestNewServer checks that NewServer validates the options and calls no factory, and that
// a server it did not make behaves as one that was shut down.
func TestNewServer(t *testing.T) {
	srv, err := sio.NewServer(sio.Options{MaxPendingAcks: -1})
	require.Error(t, err)
	require.Nil(t, srv)

	f := newFakeFactory(immediate)
	require.NoError(t, newServer(t, f).Shutdown(context.Background()))
	require.Zero(t, f.calls.Load())

	for _, srv := range []*sio.Server{nil, {}} {
		_, err := srv.Namespace(context.Background(), "/")
		require.ErrorIs(t, err, sio.ErrNamespaceClosed)
		require.NoError(t, srv.Shutdown(context.Background()))
		require.NoError(t, srv.Close())
	}
}

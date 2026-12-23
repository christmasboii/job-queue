package queue

import (
	"context"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// vanisher gives a pool a database URL with two hosts, both of them the test
// server. The first can vanish the way a machine does that loses power: open
// connections go silent and new ones are never answered.
type vanisher struct{ gone atomic.Bool }

const goneHost = "gone.test"

func (v *vanisher) install(cfg *pgxpool.Config) {
	cc := cfg.ConnConfig
	realHost, dial := cc.Host, cc.DialFunc
	real := append([]*pgconn.FallbackConfig{{Host: realHost, Port: cc.Port, TLSConfig: cc.TLSConfig}}, cc.Fallbacks...)
	cc.Host, cc.Fallbacks = goneHost, nil
	for _, f := range real[1:] { // without TLS, if the URL allows both
		cc.Fallbacks = append(cc.Fallbacks, &pgconn.FallbackConfig{Host: goneHost, Port: f.Port, TLSConfig: f.TLSConfig})
	}
	cc.Fallbacks = append(cc.Fallbacks, real...)
	cc.LookupFunc = func(_ context.Context, host string) ([]string, error) { return []string{host}, nil }
	cc.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if !strings.HasPrefix(addr, goneHost) {
			return dial(ctx, network, addr)
		}
		if v.gone.Load() {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		_, port, _ := net.SplitHostPort(addr)
		conn, err := dial(ctx, network, net.JoinHostPort(realHost, port))
		if err != nil {
			return nil, err
		}
		return &vanishingConn{conn, v}, nil
	}
}

type vanishingConn struct {
	net.Conn
	v *vanisher
}

// RemoteAddr is where pgx sends cancel requests.
func (c *vanishingConn) RemoteAddr() net.Addr { return goneAddr{} }

type goneAddr struct{}

func (goneAddr) Network() string { return "tcp" }
func (goneAddr) String() string  { return goneHost + ":5432" }

func (c *vanishingConn) Write(b []byte) (int, error) {
	if c.v.gone.Load() {
		return len(b), nil
	}
	return c.Conn.Write(b)
}

func (c *vanishingConn) Read(b []byte) (int, error) {
	for {
		n, err := c.Conn.Read(b)
		if err != nil || !c.v.gone.Load() {
			return n, err
		}
	}
}

// Every loop of a worker has a statement on its way when the database host
// vanishes. All of them must move to the next host soon.
func TestDatabaseHostVanishes(t *testing.T) {
	for name, poll := range map[string]time.Duration{"polling": 20 * time.Millisecond, "only notifications": time.Hour} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var v vanisher
			pool := newPool(t, v.install, func(cfg *pgxpool.Config) { cfg.ConnConfig.ConnectTimeout = time.Second })
			observer := newObserver(t, pool)
			client := NewClient(observer)
			cfg := testConfig(t)
			cfg.Lease = 2 * time.Second
			cfg.PollInterval = poll
			startWorker(t, pool, cfg, map[string]Handler{"k": func(context.Context, *Job) error { return nil }})
			waitState(t, client, mustEnqueue(t, client, EnqueueParams{Kind: "k"}).ID, StateCompleted)

			v.gone.Store(true)
			time.Sleep(300 * time.Millisecond) // the loops run into it
			start := time.Now()
			fresh := mustEnqueue(t, client, EnqueueParams{Kind: "k"}).ID
			ids := []int64{fresh}
			if poll < time.Minute {
				orphan := mustEnqueue(t, client, EnqueueParams{Kind: "k", RunAt: time.Now().Add(time.Hour)}).ID
				exec(t, observer, `UPDATE jobs SET state = 'running', attempt = 1, worker_id = 'dead', lease_expires_at = now() WHERE id = $1`, orphan)
				if _, err := client.UpsertSchedule(t.Context(), Schedule{Name: "s", Cron: "@every 1h", Kind: "k", NextRunAt: time.Now()}); err != nil {
					t.Fatal(err)
				}
				ids = append(ids, orphan)
				eventually(t, "the schedule fires", func() bool { return count(t, observer, `SELECT count(*) FROM jobs`) == 4 })
			}
			for _, id := range ids {
				waitState(t, client, id, StateCompleted)
			}
			if took := time.Since(start); took > 13*time.Second { // it is 15 s until pgx lets go of a connection by itself
				t.Errorf("took %v to move to the other host", took)
			}
		})
	}
}

// A statement on its way to a host that vanished must not wait for an answer
// longer than the lease allows, nor keep the next one from the other host.
func TestStatementsGiveUpOnVanishedHost(t *testing.T) {
	for name, statement := range map[string]func(context.Context, *Worker) error{
		"reap":     func(ctx context.Context, w *Worker) error { _, _, err := w.reap(ctx, reapBatch); return err },
		"schedule": func(ctx context.Context, w *Worker) error { _, err := w.fireNext(ctx); return err },
		"claim":    func(ctx context.Context, w *Worker) error { _, err := w.claim(ctx, 1); return err },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var v vanisher
			pool := newPool(t, v.install, func(cfg *pgxpool.Config) { cfg.ConnConfig.ConnectTimeout = time.Second })
			cfg := testConfig(t)
			cfg.Lease = 2 * time.Second
			w := newEngine(t, pool, cfg, "k")
			if err := statement(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			// All of the worker's connections are open and will be stuck.
			var conns []*pgxpool.Conn
			for range enginePoolSize {
				conn, err := w.db.Acquire(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				conns = append(conns, conn)
			}
			for _, conn := range conns {
				conn.Release()
			}
			v.gone.Store(true)
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			var wg sync.WaitGroup
			for range enginePoolSize {
				wg.Go(func() {
					if err := statement(ctx, w); err == nil || ctx.Err() != nil {
						t.Errorf("on the vanished host: %v, test timeout %v", err, ctx.Err())
					}
				})
			}
			wg.Wait()
			for statement(ctx, w) != nil {
				if ctx.Err() != nil {
					t.Fatal("never reached the other host")
				}
			}
		})
	}
}

func TestConnectTimeoutHasADefault(t *testing.T) {
	for set, want := range map[time.Duration]time.Duration{0: connectTimeout, time.Minute: time.Minute} {
		pool := newPool(t, func(cfg *pgxpool.Config) { cfg.ConnConfig.ConnectTimeout = set })
		w := newEngine(t, pool, testConfig(t))
		if got := w.db.Config().ConnConfig.ConnectTimeout; got != want {
			t.Errorf("%v became %v, want %v", set, got, want)
		}
	}
}

// newObserver returns a pool on the same schema that no fault reaches.
func newObserver(t *testing.T, pool *pgxpool.Pool) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams = pool.Config().ConnConfig.RuntimeParams
	p, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

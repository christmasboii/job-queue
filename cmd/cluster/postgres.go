package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/christmasboii/job-queue/internal/db"
	"github.com/christmasboii/job-queue/internal/ledger"
	"github.com/christmasboii/job-queue/queue"
)

const (
	linkPort = "5433"
	pgData   = "/var/lib/postgresql/data"
)

// serverSettings: the timeouts are what makes Postgres notice a client that
// vanished, and let go of the rows it had locked. By default it takes hours.
var serverSettings = []string{
	"-c", "tcp_keepalives_idle=5", "-c", "tcp_keepalives_interval=2", "-c", "tcp_keepalives_count=3",
	"-c", "tcp_user_timeout=10s", "-c", "idle_in_transaction_session_timeout=10s",
	// Connections of cut off nodes linger until those timeouts.
	"-c", "max_connections=400",
}

type server struct {
	*node
	volume string
	pool   *pgxpool.Pool // from this process, through a port published on localhost
}

// databaseURL uses addresses instead of names, so that a slow answer about a
// dead container's name cannot be mistaken for a slow queue.
func databaseURL(servers ...*server) string {
	var hosts []string
	for _, s := range servers {
		if s != nil {
			hosts = append(hosts, s.ip+":5432")
		}
	}
	return "postgres://postgres@" + strings.Join(hosts, ",") + "/postgres?sslmode=disable&target_session_attrs=read-write&connect_timeout=2"
}

// startDatabases sets c.db, and returns the standby if the scenario has one.
func (c *cluster) startDatabases(ctx context.Context) (standby *server, err error) {
	c.db, err = c.startServer(ctx, "pg1", nil, append([]string{"postgres"}, serverSettings...)...)
	if err != nil {
		return nil, err
	}
	if c.cfg.Scenario == scenarioFailover {
		if standby, err = c.startStandby(ctx); err != nil {
			return nil, err
		}
	}
	pool := c.db.pool
	if _, err := pool.Exec(ctx, `CREATE SCHEMA `+schema); err != nil {
		return nil, err
	}
	if err := queue.Migrate(ctx, pool); err != nil {
		return nil, err
	}
	if err := ledger.CreateTables(ctx, pool); err != nil {
		return nil, err
	}
	return standby, createObservers(ctx, pool)
}

// startServer runs the image's own entry point, or the given one.
func (c *cluster) startServer(ctx context.Context, name string, opts []string, args ...string) (*server, error) {
	volume, err := c.d.volume(ctx, name)
	if err != nil {
		return nil, err
	}
	s := &server{volume: volume}
	s.node, err = c.d.startWith(ctx, name, append(serverOptions(volume), opts...), nil, args...)
	if err != nil {
		return nil, err
	}
	return s, c.connect(ctx, s)
}

func serverOptions(volume string) []string {
	return []string{"-v", volume + ":" + pgData, "-p", "127.0.0.1::5432", "--shm-size", "256m",
		"-e", "POSTGRES_HOST_AUTH_METHOD=trust", "-e", "POSTGRES_INITDB_ARGS=--data-checksums"} // pg_rewind needs checksums
}

// connect opens s.pool and waits until the server answers.
func (c *cluster) connect(ctx context.Context, s *server) error {
	out, err := c.d.cmd(ctx, "port", s.container, "5432/tcp")
	if err != nil {
		return err
	}
	addr, _, _ := strings.Cut(out, "\n")
	s.pool, err = db.Open(ctx, "postgres://postgres@"+addr+"/postgres?sslmode=disable&connect_timeout=2", schema, 4)
	if err != nil {
		return err
	}
	return until(ctx, s.name+" answers", func(ctx context.Context) (bool, error) {
		err := s.pool.Ping(ctx)
		return err == nil, err
	})
}

func (c *cluster) startStandby(ctx context.Context) (*server, error) {
	primary := c.db
	if _, err := c.d.cmd(ctx, "exec", "-u", "postgres", primary.container, "sh", "-c",
		"echo 'host replication all all trust' >> "+pgData+"/pg_hba.conf"); err != nil {
		return nil, err
	}
	// Kept in a file, unlike serverSettings, because pg_rewind starts the server
	// by itself, and that must not recycle the WAL it is about to read.
	if _, err := primary.pool.Exec(ctx, `ALTER SYSTEM SET wal_keep_size = '1GB'`); err != nil {
		return nil, err
	}
	if _, err := primary.pool.Exec(ctx, `SELECT pg_reload_conf()`); err != nil {
		return nil, err
	}
	if _, err := c.d.cmd(ctx, "exec", "-d", primary.container, nodeBinary, "link", "-lag", c.cfg.Lag.String()); err != nil {
		return nil, err
	}
	source := fmt.Sprintf("host=%s port=%s user=postgres application_name=pg2", primary.ip, linkPort)
	script := `until gosu postgres pg_basebackup -d "$0" -D ` + pgData + ` -c fast -X stream -R; do sleep 0.5; done
		exec docker-entrypoint.sh postgres "$@"`
	standby, err := c.startServer(ctx, "pg2", []string{"--entrypoint", "bash"}, append([]string{"-c", script, source}, serverSettings...)...)
	if err != nil {
		return nil, err
	}
	return standby, c.replicateTo(ctx, "pg2")
}

// replicateTo waits until the named standby streams from the primary and, unless
// the run is asynchronous, makes every commit wait for it.
func (c *cluster) replicateTo(ctx context.Context, standby string) error {
	want := "async"
	if !c.cfg.Async {
		want = "sync"
		if _, err := c.db.pool.Exec(ctx, `ALTER SYSTEM SET synchronous_standby_names = '`+standby+`'`); err != nil {
			return err
		}
		if _, err := c.db.pool.Exec(ctx, `SELECT pg_reload_conf()`); err != nil {
			return err
		}
	}
	return until(ctx, standby+" is a streaming "+want+" standby", func(ctx context.Context) (ok bool, err error) {
		err = c.db.pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_stat_replication
			WHERE application_name = $1 AND state = 'streaming' AND sync_state = $2)`, standby, want).Scan(&ok)
		return ok, err
	})
}

// rejoin brings the old primary back as a standby of the new one. pg_rewind
// first undoes what it wrote and the new primary never received.
func (c *cluster) rejoin(ctx context.Context) error {
	old := c.old
	old.pool.Close()
	if _, err := c.db.pool.Exec(ctx, `CHECKPOINT`); err != nil { // tells pg_rewind of the new timeline
		return err
	}
	if _, err := c.d.cmd(ctx, "rm", "-f", old.container); err != nil {
		return err
	}
	source := fmt.Sprintf("host=%s user=postgres dbname=postgres application_name=pg1", c.db.ip)
	script := `gosu postgres pg_rewind --target-pgdata=` + pgData + ` --source-server="$0" -R && exec docker-entrypoint.sh postgres "$@"`
	opts := append(serverOptions(old.volume), "--entrypoint", "bash")
	if err := c.d.startAs(ctx, old.node, opts, nil, append([]string{"-c", script, source}, serverSettings...)...); err != nil {
		return err
	}
	if err := c.connect(ctx, old); err != nil {
		return err
	}
	return c.replicateTo(ctx, "pg1")
}

// refusesWrites checks that the old primary, which clients still have in their
// URL, is a read-only standby.
func (c *cluster) refusesWrites(ctx context.Context) (bool, error) {
	_, err := c.old.pool.Exec(ctx, `INSERT INTO fenced (worker, how) VALUES ('split brain', 'split brain')`)
	if err == nil {
		return false, nil
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg.Code == "25006" { // read_only_sql_transaction
		return true, nil
	}
	return false, err
}

// sameAsPrimary compares the old primary with the new one once it has caught up.
func (c *cluster) sameAsPrimary(ctx context.Context) (bool, error) {
	var lsn string
	if err := c.db.pool.QueryRow(ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&lsn); err != nil {
		return false, err
	}
	if err := until(ctx, "pg1 has caught up", func(ctx context.Context) (ok bool, err error) {
		err = c.old.pool.QueryRow(ctx, `SELECT pg_is_in_recovery() AND pg_last_wal_replay_lsn() >= $1::text::pg_lsn`, lsn).Scan(&ok)
		return ok, err
	}); err != nil {
		return false, err
	}
	var sums [2]string
	for i, s := range []*server{c.db, c.old} {
		if err := s.pool.QueryRow(ctx, `SELECT concat_ws(' ',
			(SELECT md5(string_agg(j::text, '' ORDER BY id)) FROM jobs j),
			(SELECT md5(string_agg(e::text, '' ORDER BY job_id, attempt)) FROM effects e),
			(SELECT md5(string_agg(a::text, '' ORDER BY id)) FROM accounts a))`).Scan(&sums[i]); err != nil {
			return false, err
		}
	}
	return sums[0] == sums[1], nil
}

// until polls f for up to a minute.
func until(ctx context.Context, what string, f func(context.Context) (bool, error)) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for {
		ok, err := f(ctx)
		if ok {
			return nil
		}
		if !sleep(ctx, 50*time.Millisecond) {
			return fmt.Errorf("gave up waiting until %s (%w): last error: %v", what, context.Cause(ctx), err)
		}
	}
}

// createObservers adds a record of every claim. Jobs show only their latest.
func createObservers(ctx context.Context, pool *pgxpool.Pool) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			CREATE TABLE claims (job_id bigint, attempt int, worker text, at timestamptz DEFAULT clock_timestamp());
			CREATE FUNCTION record_claim() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
				INSERT INTO claims (job_id, attempt, worker) VALUES (NEW.id, NEW.attempt, NEW.worker_id);
				RETURN NULL;
			END $$;
			CREATE TRIGGER record_claim AFTER UPDATE ON jobs FOR EACH ROW
				WHEN (NEW.attempt > OLD.attempt) EXECUTE FUNCTION record_claim();
			CREATE TABLE acked (id bigint, key text, account int, amount bigint, at timestamptz);
			CREATE TABLE faults (kind text, node text, began timestamptz, ended timestamptz)`)
		return err
	})
}

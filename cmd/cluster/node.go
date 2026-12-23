package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/christmasboii/job-queue/internal/db"
	"github.com/christmasboii/job-queue/internal/ledger"
	"github.com/christmasboii/job-queue/queue"
)

const schema = "jq_cluster"

// roles are what this program does inside the containers.
var roles = map[string]func(ctx context.Context, args []string) error{
	"worker":   runWorker,
	"producer": runProducer,
	"link":     runLink,
	"cut":      func(_ context.Context, ips []string) error { return eachPeer(ips, true) },
	"heal":     func(_ context.Context, ips []string) error { return eachPeer(ips, false) },
}

func eachPeer(ips []string, cut bool) error {
	for _, ip := range ips {
		if err := setCut(ip, cut); err != nil {
			return err
		}
	}
	return nil
}

func runWorker(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	concurrency := fs.Int("concurrency", 10, "jobs at once")
	lease := fs.Duration("lease", 3*time.Second, "job lease")
	fs.Parse(args)
	id, err := os.Hostname()
	if err != nil {
		return err
	}
	pool, err := db.Open(ctx, os.Getenv("DATABASE_URL"), schema, *concurrency)
	if err != nil {
		return err
	}
	defer pool.Close()

	w := queue.NewWorker(pool, queue.WorkerConfig{
		ID:           id,
		Concurrency:  *concurrency,
		Lease:        *lease,
		PollInterval: 100 * time.Millisecond,
		BackoffBase:  100 * time.Millisecond,
		BackoffMax:   time.Second,
		DrainTimeout: 10 * time.Second,
		Metrics:      ledger.Recorder{Pool: pool, Worker: id},
		OnError:      func(err error) { slog.Warn("worker", "error", err) },
	})
	w.Handle(ledger.Kind, func(ctx context.Context, job *queue.Job) error {
		var p ledger.Payload
		if err := json.Unmarshal(job.Payload, &p); err != nil {
			return err
		}
		work, hold := time.Duration(p.WorkUS)*time.Microsecond, time.Duration(0)
		if job.ID%10 == 0 { // does its work inside the transaction, so that cuts hit open transactions
			work, hold = 0, work
		}
		// This handler is as bad as can be: it ignores that its lease is lost
		// and keeps trying to commit until the database gives an answer. Only
		// the fencing in CompleteTx can stop it.
		time.Sleep(work)
		ctx = context.WithoutCancel(ctx)
		for giveUp := time.Now().Add(time.Minute); ; {
			err := attempt(ctx, func(ctx context.Context) error {
				return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
					if err := ledger.Apply(ctx, tx, job, id, p); err != nil {
						return err
					}
					if err := job.CompleteTx(ctx, tx); err != nil {
						return err
					}
					time.Sleep(hold)
					return nil
				})
			})
			if errors.Is(err, queue.ErrLeaseLost) {
				ledger.RecordFenced(pool, id, ledger.CompleteTx, job)
			}
			if err == nil || errors.Is(err, queue.ErrLeaseLost) || time.Now().After(giveUp) {
				return err
			}
			slog.Warn("handler", "job", job.ID, "attempt", job.Attempt, "error", err)
			time.Sleep(100 * time.Millisecond)
		}
	})
	return w.Run(ctx)
}

// attempt bounds one try, because an answer may never come.
func attempt(ctx context.Context, f func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	return f(ctx)
}

// ack is a job that Enqueue said is stored.
type ack struct {
	ID      int64     `json:"id"`
	Key     string    `json:"key"`
	Account int       `json:"account"`
	Amount  int64     `json:"amount"`
	At      time.Time `json:"at"`
}

// runProducer enqueues jobs at a steady rate and prints each one only after it
// was acknowledged. Like any careful client it repeats a call that failed, with
// the same idempotency keys, until it succeeds.
func runProducer(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("producer", flag.ExitOnError)
	jobs := fs.Int("jobs", 1000, "jobs")
	load := fs.Duration("load", time.Minute, "time to spread them over")
	work := fs.Duration("work", 300*time.Millisecond, "longest job")
	seed := fs.Uint64("seed", 1, "seed")
	fs.Parse(args)
	const senders, batch = 16, 4
	pool, err := db.Open(ctx, os.Getenv("DATABASE_URL"), schema, senders)
	if err != nil {
		return err
	}
	defer pool.Close()
	client := queue.NewClient(pool)

	batches := make(chan []queue.EnqueueParams)
	out := json.NewEncoder(os.Stdout)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for range senders {
		wg.Go(func() {
			for ps := range batches {
				var res []queue.EnqueueResult
				for ctx.Err() == nil {
					err := attempt(ctx, func(ctx context.Context) (err error) {
						res, err = client.EnqueueBatch(ctx, ps)
						return err
					})
					if err == nil {
						break
					}
					slog.Warn("producer", "error", err)
					sleep(ctx, 100*time.Millisecond)
				}
				now := time.Now()
				mu.Lock()
				for i, r := range res {
					var p ledger.Payload
					_ = json.Unmarshal(ps[i].Payload, &p) // made below
					out.Encode(ack{r.Job.ID, ps[i].IdempotencyKey, p.Account, p.Amount, now})
				}
				mu.Unlock()
			}
		})
	}
	rng := rand.New(rand.NewPCG(*seed, 2))
	start := time.Now()
	for sent := 0; sent < *jobs && ctx.Err() == nil; {
		var ps []queue.EnqueueParams
		for ; len(ps) < batch && sent < *jobs; sent++ {
			body, err := json.Marshal(ledger.Payload{
				Account: rng.IntN(ledger.Accounts), Amount: 1 + rng.Int64N(1000), WorkUS: rng.Int64N(work.Microseconds() + 1)})
			if err != nil {
				return err
			}
			// Enough attempts that no job can die of bad luck.
			ps = append(ps, queue.EnqueueParams{Kind: ledger.Kind, Payload: body, MaxAttempts: 50, IdempotencyKey: "job-" + strconv.Itoa(sent)})
		}
		select {
		case batches <- ps:
		case <-ctx.Done():
		}
		sleep(ctx, time.Until(start.Add(time.Duration(float64(*load)*float64(sent)/float64(*jobs)))))
	}
	close(batches)
	wg.Wait()
	return ctx.Err()
}

// runLink forwards connections to Postgres in its own container and holds back
// what Postgres sends by a fixed time, as a long distance line would. It dies
// with its container, and what is still on the line with it.
func runLink(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("link", flag.ExitOnError)
	listen := fs.String("listen", ":"+linkPort, "address")
	lag := fs.Duration("lag", 0, "delay")
	fs.Parse(args)
	l, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	for {
		in, err := l.Accept()
		if err != nil {
			return err
		}
		out, err := net.Dial("tcp", "127.0.0.1:5432")
		if err != nil {
			return fmt.Errorf("link: %w", err)
		}
		go func() {
			io.Copy(out, in)
			out.Close()
		}()
		go delay(in, out, *lag)
	}
}

func delay(dst io.WriteCloser, src io.Reader, lag time.Duration) {
	type chunk struct {
		data []byte
		due  time.Time
	}
	line := make(chan chunk, 1<<14)
	go func() {
		defer dst.Close()
		for c := range line {
			time.Sleep(time.Until(c.due))
			if _, err := dst.Write(c.data); err != nil {
				break
			}
		}
		for range line { // the reader must not block on a line nobody empties
		}
	}()
	defer close(line)
	for {
		buf := make([]byte, 32<<10)
		n, err := src.Read(buf)
		if n > 0 {
			line <- chunk{buf[:n], time.Now().Add(lag)}
		}
		if err != nil {
			return
		}
	}
}

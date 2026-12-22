package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/christmasboii/job-queue/queue"
)

func TestSplitList(t *testing.T) {
	if got := splitList(" a, b ,,c"); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Errorf("got %q", got)
	}
	if got := splitList(""); got != nil {
		t.Errorf("got %q", got)
	}
}

func TestDemoHandlers(t *testing.T) {
	run := func(ctx context.Context, kind, payload string) error {
		return demoHandlers[kind](ctx, &queue.Job{JobRow: queue.JobRow{Payload: json.RawMessage(payload)}})
	}
	synctest.Test(t, func(t *testing.T) {
		if err := run(t.Context(), "noop", `{}`); err != nil {
			t.Error(err)
		}
		start := time.Now()
		if err := run(t.Context(), "sleep", `{"ms":250}`); err != nil || time.Since(start) != 250*time.Millisecond {
			t.Errorf("sleep: %v after %v", err, time.Since(start))
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := run(ctx, "sleep", `{"ms":60000}`); err == nil {
			t.Error("sleep ignored its context")
		}
		if err := run(t.Context(), "sleep", `[]`); err == nil {
			t.Error("bad payload should fail")
		}
		if err := run(t.Context(), "fail", `{"message":"boom"}`); err == nil || err.Error() != "boom" {
			t.Errorf("fail: %v", err)
		}
	})
}

// A request in progress when shutdown starts must still get its answer.
func TestListenFinishesRequestsOnShutdown(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	started, release := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stopped := make(chan error, 1)
	go func() {
		stopped <- listen(ctx, addr, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			close(started)
			<-release
			io.WriteString(w, "done")
		}))
	}()
	for {
		c, err := net.Dial("tcp", addr)
		if err == nil {
			c.Close()
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	answer := make(chan string, 1)
	go func() {
		res, err := http.Get("http://" + addr)
		if err != nil {
			answer <- err.Error()
			return
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		answer <- string(b)
	}()
	<-started
	cancel()
	select {
	case err := <-stopped:
		t.Fatalf("stopped with a request in progress: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if got := <-answer; got != "done" {
		t.Errorf("answer = %q", got)
	}
	if err := <-stopped; err != nil {
		t.Error(err)
	}
}

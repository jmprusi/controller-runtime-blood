//go:build typedqueue

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"reflect"
	"sync"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type controllerJob struct {
	Key      streamKey `json:"key"`
	Priority int32     `json:"priority"`
	Steps    []string  `json:"steps"`
}

type controllerTrace struct {
	Workers int             `json:"workers"`
	Limit   int             `json:"limit"`
	Jobs    []controllerJob `json:"jobs"`
}

type controllerDigest struct {
	TypedReport
	Calls   []uint64
	Peak    int
	Invalid bool
}

func controllerCases() []controllerTrace {
	// Distinct jobs are independent. Compare the outcome for each complete
	// tuple without prescribing scheduling order across worker threads.
	jobs := []controllerJob{
		{streamKey{"a/b", "c", 1}, 0, []string{"done"}},
		{streamKey{"a", "b/c", 1}, 4, []string{"after", "done"}},
		{streamKey{}, -1, []string{"poll", "done"}},
		{streamKey{"α/β", "🌱", 2}, 1, []string{"retry", "done"}},
		{streamKey{"a", "", 0}, 0, []string{"terminal"}},
		{streamKey{"", "a", 0}, 0, []string{"retry", "retry"}},
		{streamKey{"a\nb", "x\u0000y", 10}, -3, []string{"retry", "poll", "retry", "done"}},
		{streamKey{"team", "api", 1 << 53}, 9, []string{"after", "retry", "terminal"}},
		{streamKey{"team", "api", 1<<53 + 1}, 4, []string{"poll", "poll", "done"}},
		{streamKey{"team", "api", 1<<53 + 2}, 1, []string{"retry", "after", "retry", "done"}},
	}
	return []controllerTrace{{1, 1, jobs}, {3, 8, jobs}, {4, 2, jobs}, {8, 10, jobs}, {32, 1, jobs}, {2, 2, []controllerJob{}}}
}

func runControllerTrace(t *testing.T, trace controllerTrace) controllerDigest {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	input := make(chan TypedEvent[streamKey], len(trace.Jobs))
	indices := make(map[streamKey]int, len(trace.Jobs))
	for i, job := range trace.Jobs {
		input <- TypedEvent[streamKey]{Key: job.Key, Priority: job.Priority}
		indices[job.Key] = i
	}
	close(input)
	wantPeak := min(trace.Workers, trace.Limit, len(trace.Jobs))
	digest := controllerDigest{Calls: make([]uint64, len(trace.Jobs))}
	due := make([]time.Time, len(trace.Jobs))
	var mu sync.Mutex
	active := 0
	release := make(chan struct{})
	handler := reconcile.TypedFunc[streamKey](func(ctx context.Context, key streamKey) (reconcile.Result, error) {
		mu.Lock()
		idx, ok := indices[key]
		if !ok || digest.Calls[idx] >= uint64(len(trace.Jobs[idx].Steps)) {
			digest.Invalid = true
			mu.Unlock()
			return reconcile.Result{}, reconcile.TerminalError(errors.New("unexpected call"))
		}
		if time.Now().Before(due[idx]) {
			digest.Invalid = true
		}
		step := trace.Jobs[idx].Steps[digest.Calls[idx]]
		digest.Calls[idx]++
		active++
		// Hold the first wave until every available worker has entered.
		// At capacity the remaining records must still be in the source.
		if active > digest.Peak {
			digest.Peak = active
			if active == wantPeak {
				if trace.Limit <= trace.Workers && len(input) != len(trace.Jobs)-wantPeak {
					digest.Invalid = true
				}
				close(release)
			}
		}
		mu.Unlock()
		select {
		case <-release:
		case <-ctx.Done():
			return reconcile.Result{}, ctx.Err()
		}
		mu.Lock()
		active--
		defer mu.Unlock()
		switch step {
		case "done":
			return reconcile.Result{}, nil
		case "poll":
			due[idx] = time.Now().Add(time.Millisecond)
			return reconcile.Result{Requeue: true}, nil
		case "after":
			due[idx] = time.Now().Add(4 * time.Millisecond)
			return reconcile.Result{Requeue: true, RequeueAfter: 4 * time.Millisecond}, nil
		case "retry":
			due[idx] = time.Now().Add(6 * time.Millisecond)
			return reconcile.Result{}, &APIError{Code: 429, RetryAfter: 6 * time.Millisecond}
		case "terminal":
			return reconcile.Result{}, reconcile.TerminalError(errors.New("retired"))
		default:
			panic("unknown fixture step")
		}
	})
	cfg := TypedController{Workers: trace.Workers, MaxPending: trace.Limit, Retry: RunOptions{RetryBase: time.Millisecond, RetryMax: 3 * time.Millisecond, MaxAttempts: 2}}
	report, err := RunTyped(ctx, cfg, input, handler)
	if err != nil {
		t.Fatal(err)
	}
	digest.TypedReport = report
	expected := controllerDigest{Peak: wantPeak, Calls: []uint64{}}
	if len(trace.Jobs) > 0 {
		expected.TypedReport = TypedReport{Attempts: 24, Successes: 14, Errors: 10, Retries: 7, Terminal: 2, Exhausted: 1}
	}
	for _, job := range trace.Jobs {
		expected.Calls = append(expected.Calls, uint64(len(job.Steps)))
	}
	if !reflect.DeepEqual(digest, expected) {
		t.Fatalf("reference digest %+v, want %+v", digest, expected)
	}
	return digest
}

func TestTypedControllerContractBaseline(t *testing.T) {
	for _, trace := range controllerCases() {
		runControllerTrace(t, trace)
	}
}

func TestTypedControllerLibrary(t *testing.T) {
	for _, trace := range controllerCases() {
		t.Run(fmt.Sprintf("workers=%d/limit=%d/jobs=%d", trace.Workers, trace.Limit, len(trace.Jobs)), func(t *testing.T) {
			want := runControllerTrace(t, trace)
			in, err := json.Marshal(trace)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--typed-controller")
			cmd.Env = []string{"PATH="}
			cmd.Stdin = bytes.NewReader(in)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("typed controller: %v %s", err, out)
			}
			var got controllerDigest
			if err := json.Unmarshal(out, &got); err != nil {
				t.Fatalf("invalid result %s: %v", out, err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("blood %+v, go %+v", got, want)
			}
			t.Logf("%d completed attempts, peak %d, %d retries, %d terminal, %d exhausted", got.Attempts, got.Peak, got.Retries, got.Terminal, got.Exhausted)
		})
	}
}

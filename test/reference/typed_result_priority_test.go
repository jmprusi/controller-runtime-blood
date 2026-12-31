package main

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestTypedResultPriorityHistory(t *testing.T) {
	now := time.Unix(1, 0)
	q := NewTypedQueue[int]()
	q.AddPriority(1, 11)
	var report TypedReport
	for _, step := range []struct {
		result  reconcile.Result
		err     error
		delay   time.Duration
		rank    int32
		limited int
	}{
		{reconcile.Result{Priority: new(-7), RequeueAfter: time.Hour}, &APIError{Code: 429, RetryAfter: time.Second}, time.Second, -7, 1},
		{reconcile.Result{Priority: new(0), Requeue: true}, nil, 200 * time.Millisecond, 0, 2},
		{reconcile.Result{Priority: new(19), Requeue: true, RequeueAfter: time.Minute}, nil, time.Minute, 19, 0},
		{reconcile.Result{Requeue: true}, nil, 100 * time.Millisecond, 19, 1},
	} {
		item := takeTyped(t, q, now, 1)
		if err := (typedCompletion[int]{item: item, result: step.result, err: step.err}).apply(q, &report, now); err != nil {
			t.Fatal(err)
		}
		now = now.Add(step.delay)
		due, ok := q.NextDeadline()
		if !ok || !due.Equal(now) || q.NumRequeues(1) != step.limited || q.queue.keys[q.ids[1]].priority != step.rank {
			t.Fatalf("want rank %d at %v and %d limited attempts, state %+v", step.rank, now, step.limited, q.queue.keys[q.ids[1]])
		}
	}
	if report != (TypedReport{Attempts: 4, Errors: 1, Retries: 1, Successes: 3}) {
		t.Fatal(report)
	}
	q.Finish(takeTyped(t, q, now, 1))
	emptyTyped(t, q)
}

func TestTypedResultPriorityDirty(t *testing.T) {
	now := time.Unix(1, 0)
	for _, step := range []struct {
		name   string
		result reconcile.Result
		err    error
		want   int32
		delay  time.Duration
	}{
		{"poll", reconcile.Result{Requeue: true, Priority: new(-4)}, nil, 7, 100 * time.Millisecond},
		{"retry", reconcile.Result{Priority: new(9)}, errors.New("retry"), 9, 100 * time.Millisecond},
		{"delay", reconcile.Result{RequeueAfter: time.Minute, Priority: new(14)}, nil, 14, 0},
		{"demotion", reconcile.Result{RequeueAfter: time.Minute, Priority: new(-5)}, nil, 7, 0},
		{"success", reconcile.Result{Priority: new(19)}, nil, 7, 0},
		{"terminal", reconcile.Result{Priority: new(19), Requeue: true}, reconcile.TerminalError(errors.New("stop")), 7, 0},
	} {
		t.Run(step.name, func(t *testing.T) {
			q := NewTypedQueue[int]()
			q.AddPriority(1, 21)
			item := takeTyped(t, q, now, 1)
			q.AddPriority(1, 7)
			if err := (typedCompletion[int]{item: item, result: step.result, err: step.err}).apply(q, &TypedReport{}, now); err != nil {
				t.Fatal(err)
			}
			if due, ok := q.NextDeadline(); ok != (step.delay > 0) || ok && !due.Equal(now.Add(step.delay)) {
				t.Fatal(due)
			}
			if p := q.queue.keys[q.ids[1]].priority; p != step.want {
				t.Fatal(p)
			}
			q.Finish(takeTyped(t, q, now.Add(step.delay), 1))
			emptyTyped(t, q)
		})
	}
}

func TestTypedResultPriorityRejectStale(t *testing.T) {
	now := time.Unix(1, 0)
	q := NewTypedQueue[string]()
	q.AddPriority("red", 13)
	old := takeTyped(t, q, now, "red")
	old.RequeuePriority = new(int32(-5))
	if !q.Poll(old, now) {
		t.Fatal("poll rejected")
	}
	now = now.Add(time.Second)
	live := takeTyped(t, q, now, "red")
	changed := live
	changed.Key = "blue"
	if live.RequeuePriority != nil || q.Poll(old, now) || q.Retry(changed, now, 0) || q.Running() != 1 {
		t.Fatal("bad receipt accepted")
	}
	if !q.Poll(live, now) || q.NumRequeues("red") != 2 {
		t.Fatal("lost limiter history")
	}
	q.AddPriority("peer", -4)
	now = now.Add(time.Second)
	q.Finish(takeTyped(t, q, now, "peer"))
	q.Finish(takeTyped(t, q, now, "red"))
	emptyTyped(t, q)
}

func TestTypedResultPriorityInvalid(t *testing.T) {
	if strconv.IntSize == 32 {
		return
	}
	over := int64(1) << 31
	now := time.Unix(1, 0)
	for _, step := range []struct {
		result  reconcile.Result
		err     error
		budget  int
		invalid bool
	}{
		{reconcile.Result{Priority: new(int(over))}, nil, 2, false},
		{reconcile.Result{Priority: new(int(over)), Requeue: true}, reconcile.TerminalError(errors.New("stop")), 2, false},
		{reconcile.Result{Priority: new(int(over))}, errors.New("exhausted"), 1, false},
		{reconcile.Result{Priority: new(int(over)), Requeue: true}, nil, 2, true},
		{reconcile.Result{Priority: new(int(-over - 1)), RequeueAfter: time.Second}, nil, 2, true},
		{reconcile.Result{Priority: new(int(over))}, errors.New("retry"), 0, true},
	} {
		q := NewTypedQueueWithPolicy[int](RunOptions{MaxAttempts: step.budget})
		q.Add(1)
		item := takeTyped(t, q, now, 1)
		q.AddPriority(1, 5)
		err := (typedCompletion[int]{item: item, result: step.result, err: step.err}).apply(q, &TypedReport{}, now)
		if (err != nil) != step.invalid || q.Running() != 0 || q.queue.keys[q.ids[1]].priority != 5 {
			t.Fatalf("%+v invalid priority: %v", step, err)
		}
		q.Finish(takeTyped(t, q, now, 1))
		emptyTyped(t, q)
	}
}

func TestTypedResultPriorityFailureJoinsPeers(t *testing.T) {
	if strconv.IntSize == 32 {
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	input := make(chan TypedEvent[int], 2)
	input <- TypedEvent[int]{Key: 1}
	input <- TypedEvent[int]{Key: 2}
	close(input)
	started, exited := make(chan struct{}), make(chan struct{})
	over := int64(1) << 31
	_, err := RunTyped(ctx, TypedController{Workers: 2}, input, reconcile.TypedFunc[int](func(ctx context.Context, key int) (reconcile.Result, error) {
		if key == 1 {
			close(started)
			<-ctx.Done()
			close(exited)
			return reconcile.Result{}, ctx.Err()
		}
		<-started
		return reconcile.Result{Requeue: true, Priority: new(int(over))}, nil
	}))
	if err == nil || !strings.Contains(err.Error(), "priority out of range") || ctx.Err() != nil {
		t.Fatal(err, ctx.Err())
	}
	select {
	case <-exited:
	default:
		t.Fatal("peer still running")
	}
}

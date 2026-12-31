package main

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// One worker owns the trace. Observe dispatches, not just insertion hints.
type typedPriorityProbe struct {
	priorityqueue.PriorityQueue[string]
	seen []TypedEvent[string]
}

func (p *typedPriorityProbe) GetWithPriority() (string, int, bool) {
	key, priority, stopped := p.PriorityQueue.GetWithPriority()
	if !stopped {
		p.seen = append(p.seen, TypedEvent[string]{Key: key, Priority: int32(priority)})
	}
	return key, priority, stopped
}

func TestTypedConcurrentPriorityOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		q := &typedPriorityProbe{PriorityQueue: priorityqueue.New[string]("")}
		input := make(chan TypedEvent[string])
		held := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			_, err := RunTypedConcurrent(ctx, TypedController{}, input, q, reconcile.TypedFunc[string](func(ctx context.Context, key string) (reconcile.Result, error) {
				if key == "hold" {
					select {
					case <-held:
					case <-ctx.Done():
					}
				}
				return reconcile.Result{}, nil
			}))
			done <- err
		}()
		input <- TypedEvent[string]{Key: "hold"}
		synctest.Wait()
		for _, e := range []TypedEvent[string]{{Key: "initial", Priority: -100}, {Key: "promote", Priority: -100}, {Key: "live"}, {Key: "promote", Priority: 50}, {Key: "another"}} {
			input <- e
		}
		synctest.Wait()
		close(held)
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) || !q.ShuttingDown() {
			t.Fatalf("cancel: %v", err)
		}
		want := []TypedEvent[string]{{Key: "hold"}, {Key: "promote", Priority: 50}, {Key: "live"}, {Key: "another"}, {Key: "initial", Priority: -100}}
		if !slices.Equal(q.seen, want) {
			t.Fatalf("receipts %v, want %v", q.seen, want)
		}
	})
}

func TestTypedConcurrentPriorityRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := &typedPriorityProbe{PriorityQueue: priorityqueue.New[string]("")}
		input := make(chan TypedEvent[string])
		done := make(chan error, 1)
		var report TypedReport
		var delivery []time.Duration
		start := time.Now()
		go func() {
			var err error
			report, err = RunTypedConcurrent(t.Context(), TypedController{}, input, q, reconcile.TypedFunc[string](func(context.Context, string) (reconcile.Result, error) {
				delivery = append(delivery, time.Since(start))
				switch len(q.seen) {
				case 1:
					return reconcile.Result{}, errors.New("retry")
				case 2:
					return reconcile.Result{Priority: new(-4), RequeueAfter: time.Hour}, errors.New("retry with override")
				case 3:
					return reconcile.Result{Priority: new(0), Requeue: true}, nil
				case 4:
					return reconcile.Result{Priority: new(42), RequeueAfter: time.Second}, nil
				case 5:
					return reconcile.Result{RequeueAfter: time.Second}, nil
				}
				return reconcile.Result{}, nil
			}))
			done <- err
		}()
		input <- TypedEvent[string]{Key: "a", Priority: 73}
		synctest.Wait()
		time.Sleep(3 * time.Second)
		synctest.Wait()
		close(input)
		if err := <-done; err == nil || !q.ShuttingDown() {
			t.Fatalf("closed input: %v", err)
		}
		if !slices.Equal(delivery, []time.Duration{0, 5 * time.Millisecond, 15 * time.Millisecond, 35 * time.Millisecond, 1035 * time.Millisecond, 2035 * time.Millisecond}) {
			t.Fatalf("delivery at %v", delivery)
		}
		var ranks []int32
		for _, e := range q.seen {
			ranks = append(ranks, e.Priority)
		}
		if !slices.Equal(ranks, []int32{73, 73, -4, 0, 42, 42}) || q.NumRequeues("a") != 0 || report != (TypedReport{Attempts: 6, Errors: 2, Retries: 2, Successes: 4}) {
			t.Fatalf("ranks %v, report %+v", ranks, report)
		}
	})
}

//go:build offline

package integration

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

type trigger struct {
	Enabled bool
	Keys    []string
}
type triggerEvent = event.TypedGenericEvent[trigger]
type triggerQueue = workqueue.TypedRateLimitingInterface[string]

func newTriggerQueue() triggerQueue {
	return workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
}

func checkTriggerKeys(t *testing.T, queue triggerQueue, want ...string) {
	t.Helper()
	var got []string
	for queue.Len() > 0 {
		key, stopped := queue.Get()
		if stopped {
			t.Fatal("subscriber queue stopped")
		}
		got = append(got, key)
		queue.Done(key)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got requests %q, want %q", got, want)
	}
}

// Wait only at quiescent points. A blocked handler and its full destination
// queue exercise upstream backpressure without a sleep or a server.
func TestChannelSource(t *testing.T) {
	t.Run("typed-fanout-and-drain", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			input := make(chan triggerEvent, 8)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			first, second := newTriggerQueue(), newTriggerQueue()
			defer first.ShutDown()
			defer second.ShutDown()
			channel := source.TypedChannel(input, handler.TypedFuncs[trigger, string]{
				GenericFunc: func(_ context.Context, e triggerEvent, q triggerQueue) {
					for _, key := range e.Object.Keys {
						q.Add(key)
					}
				},
			}, source.WithPredicates[trigger, string](
				predicate.TypedFuncs[trigger]{GenericFunc: func(e triggerEvent) bool { return e.Object.Enabled }},
				predicate.TypedFuncs[trigger]{GenericFunc: func(e triggerEvent) bool { return len(e.Object.Keys) < 3 }},
			), source.WithBufferSize[trigger, string](1))
			for _, q := range []triggerQueue{first, second} {
				if err := channel.Start(ctx, q); err != nil {
					t.Fatal(err)
				}
			}
			for _, e := range []trigger{
				{false, []string{"disabled"}},
				{true, []string{"too", "many", "keys"}},
				{true, []string{"one", "two"}},
				{true, []string{"one", "three"}},
				{true, []string{"four"}},
			} {
				input <- triggerEvent{Object: e}
			}
			close(input)
			synctest.Wait()
			// The workqueue, not the source, coalesces pending keys. Both
			// independently receive the same accepted stream through EOF.
			checkTriggerKeys(t, first, "one", "two", "three", "four")
			checkTriggerKeys(t, second, "one", "two", "three", "four")
		})
	})
	t.Run("bounded-and-borrowed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			input := make(chan triggerEvent, 4)
			gate := make(chan struct{})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			slow, fast := newTriggerQueue(), newTriggerQueue()
			defer slow.ShutDown()
			defer fast.ShutDown()
			channel := source.TypedChannel(input, handler.TypedFuncs[trigger, string]{
				GenericFunc: func(_ context.Context, e triggerEvent, q triggerQueue) {
					if q == slow {
						<-gate
					}
					q.Add(e.Object.Keys[0])
				},
			}, source.WithBufferSize[trigger, string](1))
			if err := channel.Start(ctx, slow); err != nil {
				t.Fatal(err)
			}
			if err := channel.Start(ctx, fast); err != nil {
				t.Fatal(err)
			}
			for _, k := range []string{"a", "b", "c", "d"} {
				input <- triggerEvent{Object: trigger{true, []string{k}}}
			}
			synctest.Wait()
			// a in the handler, b buffered, c held by the distributor.
			if len(input) != 1 {
				t.Fatalf("input len = %d, want 1", len(input))
			}
			checkTriggerKeys(t, slow)
			checkTriggerKeys(t, fast, "a", "b")
			close(gate)
			synctest.Wait()
			checkTriggerKeys(t, slow, "a", "b", "c", "d")
			checkTriggerKeys(t, fast, "c", "d")
			cancel()
			synctest.Wait()
			input <- triggerEvent{Object: trigger{true, []string{"unread"}}}
			synctest.Wait()
			if len(input) != 1 {
				t.Fatal("consumed input after cancellation")
			}
			close(input)
		})
	})
	t.Run("invalid-source", func(t *testing.T) {
		q := newTriggerQueue()
		defer q.ShutDown()
		if err := source.TypedChannel(nil, handler.TypedFuncs[trigger, string]{}).Start(t.Context(), q); err == nil {
			t.Fatal("nil source accepted")
		}
		if err := source.TypedChannel[trigger, string](make(chan triggerEvent), nil).Start(t.Context(), q); err == nil {
			t.Fatal("nil handler accepted")
		}
	})
}

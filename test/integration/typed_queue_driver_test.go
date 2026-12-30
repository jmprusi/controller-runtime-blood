//go:build offline

package integration

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// Replace FIFO storage but retain client-go's dirty set and delay scheduler.
type driverStack []string

func (s *driverStack) Len() int        { return len(*s) }
func (s *driverStack) Touch(string)    {}
func (s *driverStack) Push(key string) { *s = append(*s, key) }
func (s *driverStack) Pop() string {
	n := len(*s) - 1
	key := (*s)[n]
	*s = (*s)[:n]
	return key
}

// Exactly one worker calls these methods. Read records only at quiescence.
type driverTrace struct {
	workqueue.TypedRateLimitingInterface[string]
	retried, after, forgot, done []string
	stops                        int
}

func (q *driverTrace) AddRateLimited(k string) {
	q.retried = append(q.retried, k)
	q.TypedRateLimitingInterface.AddRateLimited(k)
}
func (q *driverTrace) AddAfter(k string, d time.Duration) {
	q.after = append(q.after, k)
	q.TypedRateLimitingInterface.AddAfter(k, d)
}
func (q *driverTrace) Forget(k string) {
	q.forgot = append(q.forgot, k)
	q.TypedRateLimitingInterface.Forget(k)
}
func (q *driverTrace) Done(k string) {
	q.done = append(q.done, k)
	q.TypedRateLimitingInterface.Done(k)
}
func (q *driverTrace) ShutDown() {
	q.stops++
	q.TypedRateLimitingInterface.ShutDown()
}

func TestTypedQueueDriver(t *testing.T) {
	for _, warm := range []bool{false, true} {
		mode := "cold"
		if warm {
			mode = "warm"
		}
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				const name = "offline-queue-driver"
				limiter := workqueue.NewTypedItemExponentialFailureRateLimiter[string](time.Second, time.Minute)
				var q *driverTrace
				var seen []string
				var at []time.Time
				var builds int
				ctl, err := controller.NewTypedUnmanaged(name, controller.TypedOptions[string]{
					SkipNameValidation: new(true), EnableWarmup: &warm, MaxConcurrentReconciles: 1,
					RateLimiter: limiter,
					NewQueue: func(n string, l workqueue.TypedRateLimiter[string]) workqueue.TypedRateLimitingInterface[string] {
						if n != name || l != limiter {
							t.Errorf("wrong queue parameters: %s, %T", n, l)
						}
						builds++
						ready := workqueue.NewTypedWithConfig(workqueue.TypedQueueConfig[string]{Queue: &driverStack{}})
						delays := workqueue.NewTypedDelayingQueueWithConfig(workqueue.TypedDelayingQueueConfig[string]{Queue: ready})
						q = &driverTrace{TypedRateLimitingInterface: workqueue.NewTypedRateLimitingQueueWithConfig(l, workqueue.TypedRateLimitingQueueConfig[string]{DelayingQueue: delays})}
						return q
					},
					Reconciler: reconcile.TypedFunc[string](func(_ context.Context, k string) (reconcile.Result, error) {
						first := !slices.Contains(seen, k)
						seen = append(seen, k)
						at = append(at, time.Now())
						if first {
							switch k {
							case "dirty":
								q.Add(k)
								q.Add(k)
							case "retry":
								return reconcile.Result{}, errors.New("retry")
							case "poll":
								return reconcile.Result{Requeue: true}, nil
							case "after":
								return reconcile.Result{RequeueAfter: 3 * time.Second}, nil
							case "terminal":
								return reconcile.Result{}, reconcile.TerminalError(errors.New("stop"))
							case "pending":
								return reconcile.Result{RequeueAfter: time.Hour}, nil
							}
						}
						return reconcile.Result{}, nil
					}),
				})
				if err != nil {
					t.Fatal(err)
				}
				err = ctl.Watch(source.TypedFunc[string](func(_ context.Context, w workqueue.TypedRateLimitingInterface[string]) error {
					for _, key := range []string{"terminal", "after", "poll", "retry", "dirty", "dirty"} {
						w.Add(key)
					}
					return nil
				}))
				if err != nil {
					t.Fatal(err)
				}
				if builds != 0 {
					t.Fatal("eager factory")
				}
				if warm {
					if err := ctl.(interface{ Warmup(context.Context) error }).Warmup(ctx); err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
					if builds != 1 || q.Len() != 5 || len(seen) != 0 {
						t.Fatal("warm-up must populate one queue without running workers")
					}
				}
				done := make(chan error, 1)
				go func() { done <- ctl.Start(ctx) }()
				synctest.Wait()
				if limiter.NumRequeues("retry") != 1 || limiter.NumRequeues("poll") != 1 {
					t.Fatal("did not use supplied rate limiter")
				}
				time.Sleep(4 * time.Second)
				synctest.Wait()
				if limiter.NumRequeues("retry") != 0 || limiter.NumRequeues("poll") != 0 {
					t.Fatal("retry and poll were not retired")
				}
				q.Add("pending")
				synctest.Wait()
				cancel()
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if builds != 1 || len(seen) != 10 || !slices.Equal(seen[:6], []string{"dirty", "dirty", "retry", "poll", "after", "terminal"}) || !slices.Equal(seen[8:], []string{"after", "pending"}) {
					t.Fatalf("factory count %d, attempts %v", builds, seen)
				}
				if !slices.Equal(q.retried, []string{"retry", "poll"}) || !slices.Equal(q.after, []string{"after", "pending"}) || !slices.Equal(q.forgot, append([]string{"dirty", "dirty", "after"}, seen[6:]...)) {
					t.Fatalf("unexpected scheduling: %+v", q)
				}
				if at[6].Sub(at[0]) != time.Second || at[7].Sub(at[0]) != time.Second || at[8].Sub(at[0]) != 3*time.Second {
					t.Fatalf("unexpected timing: %v", at)
				}
				if q.stops != 1 || !q.ShuttingDown() || len(seen) != 10 || !slices.Equal(q.done, seen) {
					t.Fatalf("shutdown count %d, attempts %v, Done %v", q.stops, seen, q.done)
				}
			})
		})
	}
}

package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type testObjectQueue struct {
	ObjectQueue
	fault  string
	closed int
}

func (d *testObjectQueue) Inspect() QueueCounts {
	s := d.ObjectQueue.Inspect()
	if d.fault == "count" {
		s.Ready++
	}
	return s
}
func (d *testObjectQueue) Take() (client.ObjectKey, bool) {
	key, ok := d.ObjectQueue.Take()
	if d.fault == "unknown" {
		key.Name = "not-enqueued"
	}
	if d.fault == "repeat" {
		key.Name = "one"
	}
	return key, ok
}
func (d *testObjectQueue) Complete(key client.ObjectKey, outcome QueueOutcome, floor time.Time) (time.Time, bool) {
	if d.fault == "early" {
		floor = floor.Add(-time.Millisecond)
	}
	if d.fault == "hold" {
		floor = floor.Add(time.Second)
	}
	return d.ObjectQueue.Complete(key, outcome, floor)
}
func (d *testObjectQueue) Shutdown() { d.closed++; d.ObjectQueue.Shutdown() }

func TestObjectQueueGuards(t *testing.T) {
	for _, fault := range []string{"count", "unknown", "repeat", "early", "hold", "capacity"} {
		t.Run(fault, func(t *testing.T) {
			q := workQueue{}
			d := &testObjectQueue{ObjectQueue: BoundedFIFO(2)("work", "dev", QueuePolicy{}), fault: fault}
			err := q.installDriver(func(string, string, QueuePolicy) ObjectQueue { return d }, "work", "dev")
			if fault == "count" {
				if err != errQueueDriver || d.closed != 1 {
					t.Fatal("bad factory not closed")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer d.Shutdown()
			one, two := client.ObjectKey{Name: "one"}, client.ObjectKey{Name: "two"}
			q.add(one)
			q.add(two)
			first := q.popReady()
			if fault == "unknown" {
				if first != nil || q.driverError() != errQueueDriver {
					t.Fatal("unknown key admitted")
				}
				return
			}
			first.running = true
			now := time.Now()
			switch fault {
			case "repeat":
				if q.popReady() != nil {
					t.Fatal("same key ran twice")
				}
			case "capacity":
				q.add(one)
				if q.driverError() != nil {
					t.Fatal("duplicate consumed capacity")
				}
				q.add(client.ObjectKey{Name: "three"})
			default:
				if err := q.complete(completion{key: one, result: reconcile.Result{RequeueAfter: time.Second}}, now); err != nil {
					t.Fatal(err)
				}
				q.checkDriver()
				if fault == "hold" {
					if err := q.driverError(); err != nil || q.nextWake() != (time.Time{}) || !q.delayed[0].due.Equal(now.Add(2*time.Second)) {
						t.Fatal("invalid extension")
					}
					q.add(one)
					if len(q.delayed) != 0 || q.driverError() != nil {
						t.Fatal("fixed wait survived fresh event")
					}
					return
				}
			}
			if q.driverError() != errQueueDriver {
				t.Fatal("unsafe queue result accepted")
			}
		})
	}
}

func TestObjectQueueFactoryShutdown(t *testing.T) {
	root := Resource{"v1", "ConfigMap", "dev"}
	b := &Binding{resource: root}
	d := &testObjectQueue{ObjectQueue: BoundedFIFO(3)("work", "dev", QueuePolicy{})}
	entry := registration{name: "work", resource: root}
	calls := 0
	entry.policy.NewQueue = func(name, scope string, p QueuePolicy) ObjectQueue {
		calls++
		if name != "work" || scope != "dev" || p.Attempts != 4 {
			t.Error("wrong queue parameters")
		}
		return d
	}
	r := Mirror{controllers: []Controller{entry.policy}, options: RunOptions{Watch: true, Cache: true, MaxAttempts: 4}, binding: b}
	ctx, stop := context.WithCancel(t.Context())
	stop()
	if err := r.runInformers(ctx, []*Binding{b}, 1, &entry, &subscription{initial: [][]*Object{nil}}); err != context.Canceled || d.closed != 1 || calls != 1 {
		t.Fatal("incorrect factory lifetime", err, calls, d.closed)
	}
}

func TestObjectQueueTenThousandTimers(t *testing.T) {
	q := workQueue{}
	if err := q.installDriver(BoundedFIFO(10000), "work", "*"); err != nil {
		t.Fatal(err)
	}
	defer q.driver.impl.Shutdown()
	now := time.Now()
	for i := range 10000 {
		key := client.ObjectKey{Namespace: "dev", Name: fmt.Sprintf("job-%d", i)}
		q.addPriority(key, -100)
		s := q.popReady()
		if s == nil || s.key != key || s.priority != 0 {
			t.Fatal("nonpriority dispatch")
		}
		s.running = true
		if err := q.complete(completion{key: key, result: reconcile.Result{RequeueAfter: time.Duration(10000-i) * time.Millisecond}}, now); err != nil {
			t.Fatal(err)
		}
		q.checkDriver()
	}
	if q.driverError() != nil || q.hasReady() || len(q.delayed) != 10000 {
		t.Fatal("missing deadline")
	}
	q.promote(now.Add(time.Hour))
	if q.driverError() != nil || len(q.delayed) != 0 || q.driver.impl.Inspect().Ready != 10000 {
		t.Fatal("promotion lost keys")
	}
}

package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// A delayed key in a client-go queue cannot be recalled by Forget. Keep a
// single permission per pending key, not another queue or a copy of the object.
// Fresh events replace pending checks. Unsolicited and obsolete wakeups cannot
// run a callback, even after a delete and recreate at the same name.
type snapshotPermit struct {
	uid  types.UID
	live bool
	due  time.Time
}

type snapshotPermits struct {
	mu      sync.Mutex
	pending map[client.ObjectKey]snapshotPermit
}

func (q *workQueue) offerObject(obj *Object, priority int32, live bool) {
	key := client.ObjectKeyFromObject(obj)
	if p := q.snapshots; p != nil {
		p.mu.Lock()
		p.pending[key] = snapshotPermit{uid: obj.UID, live: live}
		p.mu.Unlock()
	}
	q.addPriority(key, priority)
}

// A metadata-only change may promote a pending cached snapshot. It must
// never create work for an idle key or accelerate a live retry.
func (q *workQueue) raiseSnapshot(key client.ObjectKey, uid types.UID, priority int32) {
	p := q.snapshots
	p.mu.Lock()
	defer p.mu.Unlock()
	if next, ok := p.pending[key]; ok && next.uid == uid && !next.live {
		q.addPriority(key, priority)
	}
}

func (p *snapshotPermits) take(key client.ObjectKey) (snapshotPermit, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	next, ok := p.pending[key]
	delete(p.pending, key)
	return next, ok
}

// Never let a completion overwrite an offer admitted while its key was busy.
func (p *snapshotPermits) schedule(key client.ObjectKey, next snapshotPermit) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, dirty := p.pending[key]; dirty {
		return false
	}
	p.pending[key] = next
	return true
}

// Read the physical feed at dispatch, including silent updates rejected by
// event filters. This is the informer snapshot, not an API read or a request
// to wait for unrelated in-flight writes.
func (s source) currentSnapshot(key client.ObjectKey) (*Object, error) {
	res := s.binding.resource
	res.Namespace = key.Namespace
	var store *readerStore
	if s.reader != nil {
		store = s.reader.staticSource(res)
	}
	if store == nil {
		return nil, errors.New("missing concurrent primary feed")
	}
	store.mu.RLock()
	obj := store.view.objects.Get(store.resource.key(key.Namespace, key.Name))
	store.mu.RUnlock()
	return obj, nil
}

func (q *workQueue) snapshotAttempt(ctx context.Context, s source, key client.ObjectKey, priority int32) error {
	d := q.concurrent
	permit, ok := q.snapshots.take(key)
	if !ok {
		return nil
	}
	obj, err := s.currentSnapshot(key)
	if err != nil {
		return err
	}
	if obj == nil || obj.UID != permit.uid || !s.accepts(obj) {
		d.Forget(key)
		return nil
	}
	// A previous incarnation's timer may win the queue's earliest-deadline
	// rule. Re-arm any later verification without issuing an early GET.
	if left := time.Until(permit.due); left > 0 {
		if q.snapshots.schedule(key, permit) {
			q.concurrentOffer(key, int(priority), left, false)
		}
		return nil
	}
	run := func(ctx context.Context) (reconcile.Result, error) {
		if permit.live {
			return s.live(ctx, key, permit.uid)
		}
		return s.apply(ctx, obj)
	}
	call := completion{key: key, priority: priority}
	call.execute(ctx, run, q.options.ReconciliationTimeout, q.metrics)
	if ctx.Err() != nil || d.ShuttingDown() {
		return nil
	}
	if call.err != nil && (errors.Is(call.err, reconcile.TerminalError(nil)) || !retryable(call.err)) {
		d.Forget(key)
		if !q.options.IsolateErrors && !errors.Is(call.err, reconcile.TerminalError(nil)) {
			return fmt.Errorf("%s: %w", key, call.err)
		}
		return nil
	}
	if call.err == nil && !call.result.Requeue && call.result.RequeueAfter <= 0 {
		d.Forget(key)
		return nil
	}
	current, err := s.currentSnapshot(key)
	if err != nil {
		return err
	}
	if current == nil || current.UID != permit.uid || !s.accepts(current) {
		d.Forget(key)
		return nil
	}
	nextPriority, err := q.requeuePriority(&call)
	if err != nil {
		return err
	}
	retry := snapshotPermit{uid: permit.uid, live: true}
	if call.err == nil && call.result.RequeueAfter > 0 {
		d.Forget(key)
		retry.due = time.Now().Add(call.result.RequeueAfter)
		if q.snapshots.schedule(key, retry) {
			q.concurrentOffer(key, nextPriority, call.result.RequeueAfter, false)
		}
	} else if q.snapshots.schedule(key, retry) {
		q.concurrentOffer(key, nextPriority, 0, true)
		if call.err != nil && q.metrics != nil {
			q.metrics.retries.Add(1)
		}
	} else {
		d.Forget(key)
	}
	return nil
}

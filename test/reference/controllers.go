package main

import (
	"context"
	"fmt"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// A Controller either owns one annotation or runs an independent operator.
// The object is immutable. A false presence result requests removal.
type Controller struct {
	// NewQueue supplies an independent non-priority scheduler to this
	// manager registration. Requires shared, watched caches.
	NewQueue QueueFactory
	// BuiltinConcurrent selects the manager's FIFO or priority queue.
	// Only these built-ins participate in ConcurrentQueueMetrics.
	BuiltinConcurrent ConcurrentQueueMode
	// NewConcurrentQueue replaces dispatch scheduling only for a watched,
	// shared manager controller. See ConcurrentQueueFactory for its contract.
	NewConcurrentQueue ConcurrentQueueFactory
	// NewConcurrentPriorityQueue is the priority-aware alternative. The
	// queue retains the highest pending priority and the earliest deadline.
	NewConcurrentPriorityQueue ConcurrentPriorityQueueFactory
	Name                       string
	Annotation                 string
	Desired                    func(*Object) (string, bool, error)
	// Only the built-in projections opt into dropping old LIST rows.
	// Arbitrary Desired callbacks can depend on seeing both revisions.
	pureDesired bool
	// DesiredCached replaces Desired in a shared manager. It runs only in the
	// worker, after all registered sources have completed their initial LIST.
	DesiredCached func(*Object, *CacheReader) (string, bool, error)
	// After receives the original object and whether the patch succeeded.
	// The shortest positive delay wins across registered policies.
	After func(*Object, bool) (reconcile.Result, error)
	// Operator is called in a worker with the authenticated client and an
	// optional reader (only with shared informers). Selector applies to the
	// root LIST/WATCH. Eligible defaults to all objects, including deletions
	// in progress, and must be a pure predicate usable by the dispatcher.
	Operator func(context.Context, *Object, *OperatorClient, *CacheReader) (reconcile.Result, error)
	// Request runs for a key even when no object exists. The callback
	// chooses between a live read, an optional shared reader or neither.
	Request  RequestReconciler
	Source   RequestSource
	Selector string
	Eligible func(*Object) bool
	// Filter controls only enqueueing the primary event. It is independent
	// of operator eligibility, including on retries and secondary routes.
	Filter EventPredicate
	// Priority runs on the dispatcher. It must not issue requests. The
	// highest-priority callback wins when several policies share a queue.
	Priority func(*Object) int32
	// A pure per-key delay replaces exponential backoff for this controller.
	RetryDelay RetryDelay
	// Stateful alternative to RetryDelay, scoped to this controller queue.
	// RetryMax caps its delay before Retry-After and RetryQPS are applied.
	RateLimiter RateLimiter
}

func (c Controller) readsCache() bool {
	return c.DesiredCached != nil || c.Operator != nil || c.Request != nil
}

func (c Controller) accepts(obj *Object) bool {
	if c.Operator == nil && c.Request == nil {
		return eligible(obj)
	}
	return obj != nil && (c.Eligible == nil || c.Eligible(obj))
}

func (r Mirror) accepts(obj *Object) bool {
	if len(r.controllers) == 0 {
		return eligible(obj)
	}
	return r.controllers[0].accepts(obj)
}

func (r Mirror) selector() string {
	if len(r.controllers) != 0 && (r.controllers[0].Operator != nil || r.controllers[0].Request != nil) {
		return r.controllers[0].Selector
	}
	return enabled + "=true"
}

func (r Mirror) schedules() bool {
	if r.binding != nil && len(r.options.cachePeriods[r.binding.resource]) != 0 {
		return true
	}
	if r.options.VerifyAfter > 0 || r.options.ReconcileQPS > 0 || r.options.RetryQPS > 0 || r.options.SyncPeriod > 0 {
		return true
	}
	for _, c := range r.controllers {
		if c.After != nil || c.Operator != nil || c.Request != nil || c.Filter != nil {
			return true
		}
	}
	return false
}

func (r Mirror) after(ctx context.Context, obj *Object, patched bool) (reconcile.Result, error) {
	var result reconcile.Result
	if patched {
		result.RequeueAfter = r.options.VerifyAfter
	}
	for _, c := range r.controllers {
		if c.After == nil {
			continue
		}
		next, err := c.After(obj, patched)
		if err != nil {
			return reconcile.Result{}, err
		}
		result.Requeue = result.Requeue || next.Requeue
		if d := next.RequeueAfter; d > 0 && (result.RequeueAfter == 0 || d < result.RequeueAfter) {
			result.RequeueAfter = d
		}
	}
	if state, ok := ctx.Value(completionKey{}).(*completion); ok {
		state.liveUID = obj.UID
	}
	return result, nil
}

func (c Controller) validate() error {
	if c.BuiltinConcurrent != 0 && (!c.BuiltinConcurrent.valid() || c.NewConcurrentQueue != nil || c.NewConcurrentPriorityQueue != nil) {
		return fmt.Errorf("expected a single built-in concurrent queue")
	}
	if c.hasConcurrentQueue() && (c.NewQueue != nil || c.RateLimiter != nil || c.RetryDelay != nil ||
		c.Priority != nil && !c.concurrentRanked() || c.NewConcurrentQueue != nil && c.NewConcurrentPriorityQueue != nil) {
		return fmt.Errorf("a concurrent queue cannot be combined with another queue, priority or limiter")
	}
	if c.RateLimiter != nil && c.RetryDelay != nil {
		return fmt.Errorf("only one retry policy can own a queue")
	}
	if c.Source != nil && c.Request == nil {
		return fmt.Errorf("a request source requires a keyed controller")
	}
	if c.Request != nil && (c.Operator != nil || c.Eligible != nil) {
		return fmt.Errorf("a request reconciler cannot require an object callback or predicate")
	}
	if c.Operator != nil || c.Request != nil {
		if c.Name == "" || c.Annotation != "" || c.Desired != nil || c.DesiredCached != nil || c.After != nil {
			return fmt.Errorf("operator requires a name and cannot declare annotation callbacks")
		}
		return nil
	}
	if c.Name == "" || c.Annotation == "" || (c.Desired == nil) == (c.DesiredCached == nil) || c.Eligible != nil || c.Selector != "" {
		return fmt.Errorf("incomplete controller registration")
	}
	return nil
}

func (r *Mirror) Register(c Controller) error {
	if c.hasConcurrentQueue() {
		return fmt.Errorf("concurrent queues require an independent manager registration")
	}
	if c.Operator != nil || c.Request != nil {
		return fmt.Errorf("operators require an independent manager registration")
	}
	if c.Filter != nil {
		return fmt.Errorf("event filters require an independent manager registration")
	}
	if c.DesiredCached != nil {
		return fmt.Errorf("cached callbacks require a shared manager")
	}
	if err := c.validate(); err != nil {
		return err
	}
	for _, existing := range r.controllers {
		if existing.Name == c.Name || existing.Annotation == c.Annotation {
			return fmt.Errorf("duplicate controller name or annotation for %q", c.Name)
		}
	}
	if c.RetryDelay != nil || c.RateLimiter != nil {
		if r.options.retryDelay != nil || r.options.rateLimiter != nil || r.options.RetryFastAttempts != 0 {
			return fmt.Errorf("only one retry policy can own a queue")
		}
		r.options.retryDelay = c.RetryDelay
		r.options.rateLimiter = c.RateLimiter
	}
	r.controllers = append(r.controllers, c)
	return nil
}

type field struct {
	value   string
	present bool
}

func (c Controller) fields(cm *Object, reader *CacheReader) (desired, actual field, err error) {
	if c.DesiredCached != nil {
		desired.value, desired.present, err = c.DesiredCached(cm, reader.forRoot(cm))
	} else {
		desired.value, desired.present, err = c.Desired(cm)
	}
	actual.value, actual.present = cm.Annotations[c.Annotation]
	return
}

func (r Mirror) changed(old, current *Object) (bool, error) {
	if !r.accepts(current) || (old != nil && old.ResourceVersion == current.ResourceVersion) {
		return false, nil
	}
	// Any relevant change wakes the whole object. Unrelated updates still
	// refresh the store but must not replay a previously observed drift.
	changed := !r.accepts(old) || old.UID != current.UID
	drift := false
	for _, c := range r.controllers {
		// A callback may depend on any input, including a different source.
		// Never run it in the dispatcher or suppress the initial attempt.
		if c.readsCache() {
			return true, nil
		}
		want, have, err := c.fields(current, nil)
		if err != nil {
			return false, err
		}
		drift = drift || want != have
		if !changed {
			prevWant, prevHave, err := c.fields(old, nil)
			if err != nil {
				return false, err
			}
			changed = prevWant != want || prevHave != have
		}
	}
	return changed && drift, nil
}

func (r Mirror) apply(ctx context.Context, obj *Object) (reconcile.Result, error) {
	r.reader = r.reader.attempt(ctx)
	if !r.accepts(obj) {
		return reconcile.Result{}, nil
	}
	if r.options.ReconciliationTimeout > 0 {
		if state, ok := ctx.Value(completionKey{}).(*completion); ok {
			state.observedUID = obj.UID
		}
	}
	if len(r.controllers) != 0 && r.controllers[0].Operator != nil {
		// Pin both transient retries and successful delayed requeues to
		// this incarnation, even if the operation itself returns an error.
		if state, ok := ctx.Value(completionKey{}).(*completion); ok {
			state.liveUID = obj.UID
		}
		return r.controllers[0].Operator(ctx, obj, r.binding.operatorClient(), r.reader.forRoot(obj))
	}
	// Both paths generate a metadata-only optimistic merge patch. Unknown
	// custom-resource fields never pass through a typed serializer.
	var next *metav1.ObjectMeta
	for _, c := range r.controllers {
		want, have, err := c.fields(obj, r.reader)
		if err != nil {
			return reconcile.Result{}, err
		}
		if want == have {
			continue
		}
		if next == nil {
			next = obj.ObjectMeta.DeepCopy()
		}
		if want.present {
			if next.Annotations == nil {
				next.Annotations = map[string]string{}
			}
			next.Annotations[c.Annotation] = want.value
		} else {
			delete(next.Annotations, c.Annotation)
		}
	}
	if next == nil {
		return r.after(ctx, obj, false)
	}
	lock := client.MergeFromWithOptimisticLock{}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	var err error
	if r.binding != nil {
		before := &metav1.PartialObjectMetadata{TypeMeta: obj.TypeMeta, ObjectMeta: obj.ObjectMeta}
		after := &metav1.PartialObjectMetadata{TypeMeta: obj.TypeMeta, ObjectMeta: *next}
		data, encodeErr := client.MergeFromWithOptions(before, lock).Data(after)
		if encodeErr != nil {
			return reconcile.Result{}, encodeErr
		}
		path, pathErr := r.binding.objectPath(client.ObjectKeyFromObject(obj))
		if pathErr != nil {
			return reconcile.Result{}, pathErr
		}
		write, beginErr := r.reader.beginWrite(operationFor(obj, "patch"), data)
		if beginErr != nil {
			return reconcile.Result{}, beginErr
		}
		reply, callErr := r.binding.api.call(ctx, "PATCH", path, "application/merge-patch+json", data, nil)
		err = write.finish(reply, callErr)
	} else {
		before := &v1.ConfigMap{ObjectMeta: obj.ObjectMeta}
		after := &v1.ConfigMap{ObjectMeta: *next}
		err = r.Patch(ctx, after, client.MergeFromWithOptions(before, lock))
	}
	if err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	if r.metrics != nil {
		r.metrics.patches.Add(1)
	}
	if r.recorder != nil {
		r.recorder.record(obj)
	}
	return r.after(ctx, obj, true)
}

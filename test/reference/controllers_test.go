package main

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestOperatorEligibilityAndSubscriptions(t *testing.T) {
	d, r, obj := dynamicFixture(t)
	delete(obj.Labels, enabled)
	obj.DeletionTimestamp = &metav1.Time{}
	called := 0
	client := &OperatorClient{}
	policy := Controller{
		Name: "cleanup", Selector: "example.test/owned",
		Operator: func(ctx context.Context, current *Object, api *OperatorClient, reader *CacheReader) (reconcile.Result, error) {
			called++
			if api != client || current != obj || reader == nil || reader.root.uid != obj.UID {
				t.Fatal("operator did not receive the registered client and root-scoped reader")
			}
			if ready, err := reader.WatchObject(dynamicResource, "related", current); err != nil || ready {
				t.Fatalf("register dynamic dependency: %v, %v", ready, err)
			}
			return reconcile.Result{RequeueAfter: time.Second}, nil
		},
	}
	var manager Manager
	if err := manager.Register("cleanup", readerResource, policy); err != nil {
		t.Fatal(err)
	}
	bad := policy
	bad.Annotation = "example.test/invalid"
	if err := bad.validate(); err == nil {
		t.Fatal("operator also claimed an annotation")
	}
	b := &Binding{selector: policy.Selector, operator: client}
	if b.informerSelector(0) != policy.Selector || b.informerSelector(1) != "" {
		t.Fatal("root selector leaked to a secondary")
	}
	mirror := Mirror{controllers: []Controller{policy}, reader: r, binding: b}
	if mirror.selector() != policy.Selector {
		t.Fatal("unexpected live root selector")
	}
	if changed, err := mirror.changed(nil, obj); err != nil || !changed || called != 0 {
		t.Fatal("a terminating root must reach a worker without running the operator in dispatch")
	}
	if changed, err := mirror.changed(obj, obj); err != nil || changed {
		t.Fatal("duplicate resourceVersion was delivered")
	}
	d.predicates[0] = policy.accepts
	state := &completion{}
	result, err := mirror.apply(context.WithValue(t.Context(), completionKey{}, state), obj)
	if err != nil || called != 1 || result.RequeueAfter != time.Second || state.liveUID != obj.UID {
		t.Fatalf("operator result not pinned: %+v, %v", result, err)
	}
	d.observe(0, obj)
	if d.sources[0] == nil {
		t.Fatal("default operator predicate cannot suppress terminating objects")
	}
	mirror.controllers[0].Eligible = func(o *Object) bool { return o.DeletionTimestamp == nil }
	d.predicates[0] = mirror.controllers[0].accepts
	d.observe(0, obj)
	if d.sources[0] != nil {
		t.Fatal("ineligible object retained a dynamic source")
	}
	if _, err := mirror.apply(t.Context(), obj); err != nil || called != 1 {
		t.Fatal("custom eligibility was ignored on a live object")
	}
}

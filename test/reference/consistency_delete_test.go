package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func consistencyDeleteClient(r *CacheReader, trip mutationTransport) *OperatorClient {
	api := subresourceClient(trip)
	api.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
		{Name: "pods", Kind: "Pod", Namespaced: true}, {Name: "configmaps", Kind: "ConfigMap", Namespaced: true},
	}})
	api.writes = r
	return api
}

func TestConsistentNamedDelete(t *testing.T) {
	obj := readerObject("a", "7", "null")
	store, reader := consistencyFixture(t, obj)
	op := operationFor(obj, "delete")
	for flag, value := range map[string]string{
		"--precondition-resource-version": "7", "--grace-period-seconds": "0", "--propagation-policy": "Foreground",
	} {
		if err := op.setDeleteOption(flag, value); err != nil {
			t.Fatal(err)
		}
	}
	calls := 0
	api := consistencyDeleteClient(reader, func(req *http.Request) (*http.Response, error) {
		calls++
		var opts metav1.DeleteOptions
		if req.Method != "DELETE" || req.URL.Path != "/api/v1/namespaces/dev/pods/a" ||
			req.Header.Get("Content-Type") != "application/json" || json.NewDecoder(req.Body).Decode(&opts) != nil ||
			opts.Kind != "DeleteOptions" || opts.APIVersion != "v1" ||
			opts.Preconditions == nil || opts.Preconditions.UID == nil || *opts.Preconditions.UID != obj.UID ||
			opts.Preconditions.ResourceVersion == nil || *opts.Preconditions.ResourceVersion != "7" ||
			opts.GracePeriodSeconds == nil || *opts.GracePeriodSeconds != 0 ||
			opts.PropagationPolicy == nil || *opts.PropagationPolicy != metav1.DeletePropagationForeground {
			t.Fatalf("unexpected %s %s %+v", req.Method, req.URL.Path, opts)
		}
		if len(store.progress.active) != 1 {
			t.Fatal("missing reservation during DELETE")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))}, nil
	})
	if _, err := api.Execute(t.Context(), op, nil); err != nil {
		t.Fatal(err)
	}
	if op.deleteOptions.Preconditions.UID != nil || len(store.progress.deletes) != 1 || calls != 1 {
		t.Fatal("mutated caller options, replayed DELETE or lost its pending UID")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Millisecond)
	defer cancel()
	if _, err := api.Execute(ctx, op, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second DELETE should wait for the first: %v", err)
	}
	if err := store.change(obj, true); err != nil {
		t.Fatal(err)
	}
	if _, err := api.Execute(t.Context(), op, nil); err == nil || calls != 1 {
		t.Fatal("uncached identity permitted delete")
	}
	if len(store.progress.active)+len(store.progress.deletes) != 0 {
		t.Fatal("leaked deletion")
	}
}

func TestConsistentNamedDeleteGuard(t *testing.T) {
	obj := readerObject("a", "7", "null")
	obj.UID = ""
	store, reader := consistencyFixture(t, obj)
	var bodies []string
	api := consistencyDeleteClient(reader, func(req *http.Request) (*http.Response, error) {
		if req.Method != "DELETE" {
			t.Fatal("unexpected live lookup")
		}
		raw, err := io.ReadAll(req.Body)
		if err != nil {
			t.Fatal(err)
		}
		bodies = append(bodies, string(raw))
		return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
	})
	op := operationFor(obj, "delete")
	collection := operation{verb: "delete-collection", version: "v1", kind: "Pod", namespace: "dev"}
	for _, bad := range []operation{op, collection} {
		if _, err := api.Execute(t.Context(), bad, nil); err == nil {
			t.Fatal("no reliable UID")
		}
	}
	if len(bodies) != 0 {
		t.Fatal("invalid inputs reached HTTP")
	}
	if _, err := api.WithoutReadYourWrites().Execute(t.Context(), op, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := api.WithoutReadYourWrites().Execute(t.Context(), collection, nil); err != nil {
		t.Fatal(err)
	}
	op.dryRun = true
	if _, err := api.Execute(t.Context(), op, nil); err != nil {
		t.Fatal(err)
	}
	op.dryRun = false
	op.namespace = "prod"
	if _, err := api.Execute(t.Context(), op, nil); err != nil {
		t.Fatal(err)
	}
	if len(bodies) != 4 || bodies[0] != "" || !strings.Contains(bodies[1], "DeleteOptions") ||
		!strings.Contains(bodies[2], `"dryRun":["All"]`) || bodies[3] != "" ||
		len(store.progress.active)+len(store.progress.deletes) != 0 {
		t.Fatalf("bypass, dry run or unwatched scope changed: %+v", bodies)
	}
}

func TestConsistentNamedDeleteDynamic(t *testing.T) {
	d, r, root := dynamicConsistencyFixture(t)
	item := dynamicItem("red", "7")
	requireDynamicWatch(t, r, root, "red", false)
	requireTriggers(t, d, informerUpdate{items: []*Object{item}, version: "8"}, r.root)
	store := d.lookup(r, dynamicResource)
	op := operationFor(item, "delete")
	calls := 0
	api := consistencyDeleteClient(r, func(req *http.Request) (*http.Response, error) {
		calls++
		var opts metav1.DeleteOptions
		if json.NewDecoder(req.Body).Decode(&opts) != nil || opts.Preconditions == nil ||
			opts.Preconditions.UID == nil || *opts.Preconditions.UID != item.UID || opts.Preconditions.ResourceVersion != nil {
			t.Fatal("expected a UID precondition only")
		}
		return &http.Response{StatusCode: 409, Body: http.NoBody}, nil
	})
	if _, err := api.Execute(t.Context(), op, nil); err == nil || calls != 1 ||
		len(store.progress.deletes)+len(store.progress.active) != 0 {
		t.Fatalf("conflict failed to clear tracked deletion after %d calls: %v", calls, err)
	}
	finishCacheWrite(t, beginCacheWrite(t, r, item, "patch"), dynamicItem("red", "10"))
	result, _ := pendingDynamicRead(t, r, func(v *CacheReader) error {
		_, err := api.Execute(v.waitContext, op, nil)
		return err
	})
	d.forget(r.id, root)
	var status *APIError
	if err := <-result; !errors.As(err, &status) || status.Reason != "DynamicFeedRetired" || calls != 1 {
		t.Fatalf("retirement allowed a DELETE after %d calls: %v", calls, err)
	}
}

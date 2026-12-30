package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestSourceIdentity(t *testing.T) {
	m := Manager{Endpoint: "https://example.test", Options: RunOptions{CAFile: "ca", TokenFile: "token"}}
	b := &Binding{resource: Resource{"v1", "Pod", "dev"}, api: &apiClient{token: "before"}, path: "/api/v1/namespaces/dev/pods", selector: enabled + "=true"}
	original := m.keyFor(b, 1)
	if original != m.keyFor(b, 2) || original == m.keyFor(b, 0) {
		t.Fatal("only levels with identical selectors may share")
	}
	b.api.token = "after"
	if original == m.keyFor(b, 1) {
		t.Fatal("token rotation must separate sources even when the file path is unchanged")
	}
}

func TestDeliveryRemapsAndCancels(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	updates := make(chan informerUpdate, 1)
	sink := delivery{level: 3, updates: updates}
	update := informerUpdate{level: 1, expired: true}
	if !sink.send(ctx, update) {
		t.Fatal("unable to deliver expiry")
	}
	cancel()
	if sink.send(ctx, update) {
		t.Fatal("blocked delivery did not stop on cancellation")
	}
	if got := <-updates; got.level != 3 || !got.expired || update.level != 1 {
		t.Fatal("subscriber level was not set independently")
	}
}

func TestReaderRegistrationAndDispatch(t *testing.T) {
	var m Manager
	c := Controller{Name: "custom", Annotation: "example.com/custom",
		DesiredCached: func(*Object, *CacheReader) (string, bool, error) {
			t.Fatal("cached callback ran in dispatcher")
			return "", false, nil
		},
	}
	resource := Resource{"v1", "Pod", "dev"}
	if err := m.Register("pods", resource, c); err != nil {
		t.Fatal(err)
	}
	if err := m.IndexField("pods", "v1", "ConfigMap", "metadata.name"); err == nil {
		t.Fatal("accepted index on a source outside the registration")
	}
	if err := m.IndexField("pods", "v1", "Pod", "spec.nodeName"); err != nil {
		t.Fatal(err)
	}
	if err := m.IndexField("pods", "v1", "Pod", "spec.nodeName"); err == nil {
		t.Fatal("accepted duplicate index")
	}
	if err := m.Run(context.Background()); err == nil || err.Error() != "cache readers require --share-informers" {
		t.Fatalf("unshared registration should fail before discovery, got %v", err)
	}
	r := Mirror{controllers: []Controller{c}}
	root := &Object{}
	root.Labels = map[string]string{enabled: "true"}
	root.ResourceVersion = "1"
	if changed, err := r.changed(nil, root); err != nil || !changed {
		t.Fatal("missing initial worker dispatch")
	}
	if changed, err := r.changed(root, root); err != nil || changed {
		t.Fatal("duplicate version was forwarded")
	}
	next := *root
	next.ResourceVersion = "2"
	if changed, err := r.changed(root, &next); err != nil || !changed {
		t.Fatal("eligible update was suppressed")
	}
}

func TestDynamicReadinessOverlapsControllerRelists(t *testing.T) {
	health := &lifecycle{all: 1}
	probe := diagnostics{state: health, probes: true}
	check := func(want int) {
		t.Helper()
		w := httptest.NewRecorder()
		probe.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if w.Code != want {
			t.Fatalf("GET /readyz status %d, want %d", w.Code, want)
		}
	}
	health.setReady(0, true)
	check(200)
	health.pending.Add(2)
	check(503)
	health.pending.Add(-1)
	check(503)
	health.setReady(0, false)
	health.pending.Add(-1)
	check(503)
	health.setReady(0, true)
	check(200)
}

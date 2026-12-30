package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
)

func TestWatchListStatusType(t *testing.T) {
	for _, invalid := range []string{
		`{"type":"ERROR","object":{"code":410}}`,
		`{"type":"ERROR","object":{"apiVersion":"v1","kind":"ConfigMap","code":410}}`,
		`{"type":"ERROR","object":{"apiVersion":"other/v1","kind":"Status","code":410}}`,
	} {
		if err := watchJSON(strings.NewReader(invalid), nil); err == nil || fallbackWatchList(err) {
			t.Fatalf("malformed watch status triggered fallback: %s", invalid)
		}
	}
	expired := `{"type":"ERROR","object":{"apiVersion":"v1","kind":"Status","code":410,"reason":"Expired"}}`
	if !fallbackWatchList(watchJSON(strings.NewReader(expired), nil)) {
		t.Fatal("expected expired status")
	}
}

func TestWatchListInitialBoundary(t *testing.T) {
	r := Resource{Version: "v1", Kind: "ConfigMap", Namespace: "*"}
	s := initialEvents{}
	for _, ns := range []string{"dev", "qa"} {
		obj := &Object{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: ns}}
		if end, err := s.add(r, watch.Added, obj); err != nil || end {
			t.Fatal("distinct namespace keys must be collected")
		}
	}
	if _, err := s.add(r, watch.Added, s.items[0]); err == nil {
		t.Fatal("duplicate initial key")
	}
	if _, err := s.add(r, watch.Deleted, s.items[1]); err == nil {
		t.Fatal("delete during snapshot")
	}
	b := Binding{resource: r, metadataOnly: true, stripManagedFields: true}
	for _, v := range []string{"", "false", "True", "true"} {
		raw := fmt.Sprintf(`{"apiVersion":"meta.k8s.io/v1","kind":"PartialObjectMetadata","metadata":{"resourceVersion":"10","managedFields":[{}],"annotations":{"k8s.io/initial-events-end":%q}}}`, v)
		marker, err := b.observedObject([]byte(raw), false, true)
		if err != nil {
			t.Fatal(err)
		}
		if end, err := s.add(r, watch.Bookmark, marker); err != nil || end != (v == "true") || len(s.items) != 2 {
			t.Fatalf("unexpected end marker handling for %q", v)
		}
	}
}

func TestWatchListTimeoutAndFallback(t *testing.T) {
	ctx, _, cancel := initialWatchContext(t.Context(), time.Millisecond)
	defer cancel()
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("initial watch failed to time out")
	}
	live, timer, stop := initialWatchContext(t.Context(), time.Hour)
	defer stop()
	if !timer.Stop() || live.Err() != nil {
		t.Fatal("stopping timeout must preserve live stream")
	}
	for _, err := range []error{
		statusError(403, metav1.Status{Code: 410, Reason: metav1.StatusReasonExpired}),
		statusError(400, metav1.Status{Code: 401, Reason: metav1.StatusReasonUnauthorized}),
		context.Canceled,
	} {
		if fallbackWatchList(err) {
			t.Fatalf("unexpected fallback: %v", err)
		}
	}
}

func TestWatchListReplacementCursor(t *testing.T) {
	const expired = `{"type":"ERROR","object":{"apiVersion":"v1","kind":"Status","code":410,"reason":"Expired"}}`
	marker := func(rv string) string {
		return fmt.Sprintf(`{"type":"BOOKMARK","object":{"apiVersion":"v1","kind":"ConfigMap","metadata":{"resourceVersion":%q,"annotations":{"k8s.io/initial-events-end":"true"}}}}`, rv)
	}
	add := func(rv string) string {
		return fmt.Sprintf(`{"type":"ADDED","object":{"apiVersion":"v1","kind":"ConfigMap","metadata":{"namespace":"dev","name":"a","uid":"uid-1","resourceVersion":%q}}}`, rv)
	}
	steps := []struct{ rv, events string }{
		{"", marker("initial") + add("live+/=") + expired},
		{"live+/=", add("uncommitted") + expired},
		{"", add("older") + marker("snapshot") + expired},
		{"snapshot", marker("empty") + add("last")},
	}
	var calls int
	api := subresourceClient(func(req *http.Request) (*http.Response, error) {
		if calls == len(steps) {
			t.Fatalf("unexpected call: %s", req.URL)
		}
		step := steps[calls]
		calls++
		q := req.URL.Query()
		if q.Get("resourceVersion") != step.rv || q.Has("resourceVersion") != (step.rv != "") ||
			q.Get("watch") != "true" || q.Get("sendInitialEvents") != "true" ||
			q.Get("resourceVersionMatch") != "NotOlderThan" || q.Get("allowWatchBookmarks") != "true" {
			t.Fatalf("request %d: unexpected query: %v", calls, q)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(step.events))}, nil
	}).api
	b := Binding{api: api, resource: Resource{Version: "v1", Kind: "ConfigMap", Namespace: "dev"}, path: "/api/v1/namespaces/dev/configmaps", noBookmarks: true}
	var sequence []string
	err := b.watchListFeed(t.Context(), 0, func(items []*Object) bool {
		sequence = append(sequence, fmt.Sprintf("initial %d", len(items)))
		return true
	}, func(update informerUpdate) bool {
		switch {
		case update.expired:
			sequence = append(sequence, "expired")
		case update.event.Object != nil:
			rv := update.event.Object.(*Object).ResourceVersion
			sequence = append(sequence, "event "+rv)
			return rv != "last"
		default:
			sequence = append(sequence, "snapshot "+update.version)
			for _, item := range update.items {
				sequence = append(sequence, "row "+item.ResourceVersion)
			}
		}
		return true
	})
	want := []string{"initial 0", "event live+/=", "expired", "snapshot snapshot", "row older", "expired", "snapshot empty", "event last"}
	if err != nil || calls != len(steps) || !slices.Equal(sequence, want) {
		t.Fatalf("watch made %d calls, delivered %v, error %v", calls, sequence, err)
	}
}

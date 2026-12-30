package main

import (
	"context"
	"fmt"
	"slices"
	"testing"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Exercise the actual seed lifetime without holding an HTTP response or
// relying on a particular GC schedule for the retained-object assertion.
type compactList struct {
	client.WithWatch
	items []v1.ConfigMap
}

func (l compactList) List(_ context.Context, out client.ObjectList, _ ...client.ListOption) error {
	out.(*v1.ConfigMapList).Items = l.items
	return nil
}

func compactRow(name, rv, want, have string) v1.ConfigMap {
	return v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "dev", ResourceVersion: rv,
			Labels:      map[string]string{enabled: "true"},
			Annotations: map[string]string{"mirror.blood.dev/message": have},
		},
		Data: map[string]string{"message": want},
	}
}

func compactSource(t *testing.T, rows []v1.ConfigMap) source {
	t.Helper()
	s := source{namespace: "dev", store: map[client.ObjectKey]*Object{}}
	s.WithWatch = compactList{items: rows}
	for _, name := range []string{"message", "owner"} {
		if err := s.registerSample(name); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func TestCompactSeedRetainsOnlyPendingOrDuplicateRows(t *testing.T) {
	const n = 10000
	rows := make([]v1.ConfigMap, n)
	for i := range rows {
		rows[i] = compactRow(fmt.Sprintf("row-%d", i), "first", "a", "a")
		if i%2 == 1 {
			rows[i].Labels = nil
			rows[i].Data["message"] = "ignored"
		}
	}
	rows = append(rows,
		compactRow("row-0", "new", "b", "a"),      // earlier row converged
		compactRow("row-1", "new", "b", "a"),      // earlier row ineligible
		compactRow("row-2", "first", "b", "a"),    // duplicate must become the new baseline
		compactRow("row-2", "new", "b", "a"),      // drift unchanged since suppressed duplicate
		compactRow("row-4", "new", "b", "b"),      // still converged
		compactRow("row-0", "new", "latest", "a"), // replaces pending object
	)
	s := compactSource(t, rows)
	var q workQueue
	if _, err := s.seed(t.Context(), &q); err != nil {
		t.Fatal(err)
	}
	if len(s.store) != 3 || len(q.keys) != 2 || s.versions != nil {
		t.Fatalf("retained %d objects, %d pending keys and %d versions", len(s.store), len(q.keys), len(s.versions))
	}
	for name, want := range map[string]string{"row-0": "latest", "row-1": "b", "row-2": "b"} {
		key := client.ObjectKey{Namespace: "dev", Name: name}
		obj := s.store[key]
		if obj == nil || obj.Data["message"] != want || obj.ResourceVersion != "new" || (q.keys[key] != nil) != (name != "row-2") {
			t.Errorf("unexpected retained row or queue state for %s: %#v", name, obj)
		}
	}
}

func TestCompactSeedOnlyBuiltInOneShot(t *testing.T) {
	rows := []v1.ConfigMap{compactRow("item", "1", "a", "a"), compactRow("item", "2", "a", "a")}
	for _, mode := range []string{"watch", "custom", "filter", "reader"} {
		t.Run(mode, func(t *testing.T) {
			s := compactSource(t, rows)
			var seen []string
			switch mode {
			case "watch":
				s.options.Watch = true
			case "custom":
				custom, err := sampleController("message")
				if err != nil {
					t.Fatal(err)
				}
				original := custom.Desired
				custom.Desired = func(obj *Object) (string, bool, error) {
					seen = append(seen, obj.ResourceVersion)
					return original(obj)
				}
				s.controllers[0] = custom
			case "filter":
				s.controllers[0].Filter = func(ObjectEvent) bool { return false }
			case "reader":
				s.reader = &CacheReader{}
			}
			var q workQueue
			if _, err := s.seed(t.Context(), &q); err != nil {
				t.Fatal(err)
			}
			obj := s.store[client.ObjectKey{Namespace: "dev", Name: "item"}]
			if obj == nil || obj.ResourceVersion != "2" || len(q.keys) != 0 {
				t.Fatalf("unexpected store or pending state: %#v", obj)
			}
			if mode == "custom" && !slices.Equal(seen, []string{"1", "2", "1"}) {
				t.Fatalf("custom projection lost old-object comparisons: %q", seen)
			}
		})
	}
}

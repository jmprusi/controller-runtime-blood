//go:build parity || resources

// Package integration compares the binaries directly. Run with make test-parity.
package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

const path = "/api/v1/namespaces/sample/configmaps"
const prefix = "mirror.blood.dev/"

type object = map[string]any

// Enumerate four independent states for each source and destination. The
// nonempty values include characters that must survive JSON round trips.
func matrix() []object {
	var items []object
	for i := range 256 {
		data, annotations := object{}, object{}
		put := func(fields object, key string, digit int) {
			if digit%4 != 0 {
				fields[key] = []string{"", "", "alpha", "é🩸\n\"{}\\\t"}[digit%4]
			}
		}
		put(data, "message", i)
		put(annotations, prefix+"message", i/4)
		put(data, "owner", i/16)
		put(annotations, prefix+"owner", i/64)
		if i%3 == 0 {
			annotations["other"] = "untouched"
		}
		items = append(items, object{"apiVersion": "v1", "kind": "ConfigMap", "data": data,
			"metadata": object{"name": fmt.Sprintf("cm-%d", i), "namespace": "sample",
				"resourceVersion": fmt.Sprintf("rv-%d", i), "annotations": annotations,
				"labels": object{prefix + "enabled": "true"}}})
	}
	return items
}

// Compare per-object request order. Independent workers may run in any order.
type trace map[string][]object

type resourceCase struct {
	version, kind, plural, discovery, collection string
}

func (res resourceCase) capture(t *testing.T, binary string, items []object, flags []string) trace {
	t.Helper()
	byPath := map[string]object{}
	for _, cm := range items {
		byPath[res.collection+"/"+cm["metadata"].(object)["name"].(string)] = cm
	}
	var mu sync.Mutex
	got := trace{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		p := r.URL.Path
		entry := object{"method": r.Method, "query": r.URL.Query()}
		w.Header().Set("Content-Type", "application/json")
		reply := byPath[p]
		switch {
		case p == res.discovery && r.Method == "GET":
			reply = object{"apiVersion": "v1", "kind": "APIResourceList", "groupVersion": res.version,
				"resources": []object{{"name": res.plural, "kind": res.kind, "namespaced": true}}}
		case p == res.collection && r.Method == "GET":
			reply = object{"apiVersion": res.version, "kind": res.kind + "List", "items": items}
		case reply == nil:
			t.Errorf("unexpected path %s", p)
			w.WriteHeader(400)
			return
		case r.Method == "PATCH":
			var body object
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			entry["body"], entry["type"] = body, r.Header.Get("Content-Type")
			// A matching mistake in both controllers must not overwrite
			// unrelated fields or skip the optimistic lock.
			meta, ok := body["metadata"].(object)
			if !ok || len(body) != 1 || len(meta) != 2 || meta["resourceVersion"] != reply["metadata"].(object)["resourceVersion"] {
				t.Errorf("unexpected patch on %s: %v", p, body)
			}
			if _, ok := meta["annotations"]; !ok || entry["type"] != "application/merge-patch+json" {
				t.Errorf("expected annotation merge patch on %s, got %v", p, entry)
			}
		case r.Method != "GET":
			t.Errorf("unexpected method %s", r.Method)
		}
		got[p] = append(got[p], entry)
		if err := json.NewEncoder(w).Encode(reply); err != nil {
			t.Error(err)
		}
	}))
	port := strings.TrimPrefix(server.URL, "http://127.0.0.1:")
	args := []string{port, "sample"}
	if res.discovery != "" {
		args = []string{"reconcile", port, res.version, res.kind, "--namespace=sample"}
	}
	args = append(append(args, "--workers=4"), flags...)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Env = []string{"PATH="}
	out, err := cmd.CombinedOutput()
	server.Close()
	if err != nil {
		t.Fatalf("%s %v: %v\n%s", binary, flags, err, out)
	}
	if res.discovery != "" && len(got[res.discovery]) != 1 {
		t.Fatalf("%s issued %d discovery requests", binary, len(got[res.discovery]))
	}
	if len(got[res.collection]) != 1 {
		t.Fatalf("%s issued %d lists", binary, len(got[res.collection]))
	}
	return got
}

func TestParity(t *testing.T) {
	for name, res := range map[string]resourceCase{
		"legacy": {version: "v1", kind: "ConfigMap", collection: path},
		"core":   {version: "v1", kind: "ConfigMap", plural: "configmaps", discovery: "/api/v1", collection: path},
		"custom": {version: "lab.example/v1", kind: "Person", plural: "people", discovery: "/apis/lab.example/v1", collection: "/apis/lab.example/v1/namespaces/sample/people"},
	} {
		t.Run(name, func(t *testing.T) { res.compare(t) })
	}
}

func (res resourceCase) compare(t *testing.T) {
	items := matrix()
	if res.kind != "ConfigMap" {
		for _, item := range items {
			item["apiVersion"], item["kind"] = res.version, res.kind
			spec := item["data"].(object)
			spec["opaque"] = []any{nil, true, int64(9007199254740993)}
			item["spec"] = spec
			delete(item, "data")
		}
	}
	for _, name := range []string{"message", "owner", "message+owner"} {
		for _, cached := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/cache=%t", name, cached), func(t *testing.T) {
				var flags []string
				for _, c := range strings.Split(name, "+") {
					flags = append(flags, "--controller="+c)
				}
				if cached {
					flags = append(flags, "--cache")
				}
				want := res.capture(t, "../../.build/reference", items, flags)
				got := res.capture(t, "../../.build/mirror", items, flags)
				// For one pair, 4 of 16 source/destination combinations
				// agree. With two active pairs both must agree to skip work.
				converged := len(items) / 4
				if name == "message+owner" {
					converged /= 4
				}
				expectedReads := len(items)
				if cached {
					expectedReads = 0
				}
				var reads, writes int
				for k, calls := range want {
					if !reflect.DeepEqual(calls, got[k]) {
						t.Fatalf("%s\nGo %v\nBlood %v", k, calls, got[k])
					}
					if k != res.collection && k != res.discovery {
						for _, call := range calls {
							switch call["method"] {
							case "GET":
								reads++
							case "PATCH":
								writes++
							}
						}
					}
				}
				for k := range got {
					if _, ok := want[k]; !ok {
						t.Fatalf("unexpected Blood calls on %s: %v", k, got[k])
					}
				}
				if reads != expectedReads || writes != len(items)-converged {
					t.Fatalf("got %d GETs and %d PATCHes, want %d and %d", reads, writes, expectedReads, len(items)-converged)
				}
			})
		}
	}
}

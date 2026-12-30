package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestAssignmentProjection(t *testing.T) {
	req := Request{Resource: Resource{Namespace: "dev"}}
	root := readerObject("first", "1", "null")
	root.Raw = json.RawMessage(`{"spec":{"target":"cm.prod","shard":9223372036854775807}}`)
	event, ok, err := projectAssignment(req, root)
	if err != nil || !ok || event.Key != (assignmentKey{"dev", "cm.prod", 9223372036854775807}) {
		t.Fatalf("wrong projection: %v %v %v", event, ok, err)
	}
	for _, spec := range []string{
		`{"target":"private/value","shard":1}`,
		`{"target":"private","shard":"2"}`,
		`{"target":"private","shard":-0}`,
		`{"target":"private","shard":1e0}`,
		`{"target":"private","shard":9223372036854775808}`,
		`{"target":"private","shard":0,"shard":1}`,
		`{"target":"private","shard":1,"targ\u0065t":"other"}`,
	} {
		root.Raw = json.RawMessage(`{"spec":` + spec + `}`)
		_, send, err := projectAssignment(req, root)
		if send || !errors.Is(err, reconcile.TerminalError(nil)) || strings.Contains(err.Error(), "private") {
			t.Fatalf("invalid projection: send=%v err=%v", send, err)
		}
	}
}

// A single leader-only client can serve multiple typed workers. Concurrent
// misses share one discovery round trip, never an object lookup.
func TestAssignmentConcurrentDiscovery(t *testing.T) {
	var discoveries, reads atomic.Int32
	api := subresourceClient(func(req *http.Request) (*http.Response, error) {
		var body string
		switch req.Method + " " + req.URL.Path {
		case "GET /api/v1":
			discoveries.Add(1)
			body = `{"groupVersion":"v1","resources":[{"name":"configmaps","kind":"ConfigMap","namespaced":true}]}`
		case "GET /api/v1/namespaces/dev/configmaps/cm":
			reads.Add(1)
			body = `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"cm","namespace":"dev","uid":"uid","resourceVersion":"1"},"data":{"shard-1":"ready","shard-2":"ready"}}`
		default:
			return nil, errors.New("unexpected write or lookup")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	var workers sync.WaitGroup
	for i := range 32 {
		workers.Go(func() {
			if _, err := reconcileAssignment(t.Context(), assignmentKey{"dev", "cm", uint64(1 + i%2)}, api); err != nil {
				t.Error(err)
			}
		})
	}
	workers.Wait()
	if discoveries.Load() != 1 || reads.Load() != 32 {
		t.Fatalf("discovery requests=%d, object reads=%d", discoveries.Load(), reads.Load())
	}
}

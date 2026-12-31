package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clientfeatures "k8s.io/client-go/features"
	clientfeaturestesting "k8s.io/client-go/features/testing"
	"k8s.io/client-go/rest"
	tools "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestReflectorRecoveryUpstream(t *testing.T) {
	clientfeaturestesting.SetFeatureDuringTest(t, clientfeatures.WatchListClient, false)
	checkReflectorRecovery(t, func(ctx context.Context, endpoint string, out *os.File) (err error) {
		gv := core.SchemeGroupVersion
		mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{gv})
		mapper.Add(gv.WithKind("ConfigMap"), meta.RESTScopeNamespace)
		write := json.NewEncoder(out)
		reader, err := cache.New(&rest.Config{Host: endpoint, Proxy: http.ProxyURL(nil)}, cache.Options{
			Mapper:                      mapper,
			DefaultNamespaces:           map[string]cache.Config{"dev": {}},
			ReaderFailOnMissingInformer: true,
			DefaultWatchErrorHandler: func(_ context.Context, r *tools.Reflector, err error) {
				// client-go wraps LIST errors. The diagnostics can include server
				// text and never become part of the application record.
				var status apierrors.APIStatus
				if !errors.As(err, &status) {
					t.Error("unexpected non-status reflector failure")
					return
				}
				op := "watch"
				if strings.HasPrefix(err.Error(), "failed to list ") {
					op = "list"
				}
				if (op == "list" && r.LastSyncResourceVersion() != "") || (op == "watch" && r.LastSyncResourceVersion() != "10") {
					t.Error("unexpected callback cursor")
				}
				if write.Encode(map[string]any{"operation": op, "apiVersion": "v1", "kind": "ConfigMap", "namespace": "dev", "code": status.Status().Code}) != nil {
					t.Error("cannot write callback")
				}
			},
		})
		if err != nil {
			return err
		}
		if _, err = reader.GetInformer(ctx, &core.ConfigMap{}); err != nil {
			return err
		}
		ctx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- reader.Start(ctx) }()
		defer func() {
			cancel()
			if stopped := <-done; err == nil {
				err = stopped
			}
		}()
		if !reader.WaitForCacheSync(ctx) {
			return fmt.Errorf("reflector did not initialize")
		}
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			var row core.ConfigMap
			err = reader.Get(ctx, client.ObjectKey{Namespace: "dev", Name: "observed"}, &row)
			if err == nil {
				return write.Encode(map[string]string{"name": row.Name, "uid": string(row.UID), "rv": row.ResourceVersion, "message": row.Data["message"]})
			}
			if !apierrors.IsNotFound(err) {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-tick.C:
			}
		}
	})
}

// A file-backed output stream makes each synchronous write observable to the
// next request handler without polling or racing a stdout pipe consumer.
func checkReflectorRecovery(t *testing.T, run func(context.Context, string, *os.File) error) {
	t.Helper()
	dst, err := os.CreateTemp(t.TempDir(), "callbacks")
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	expect := []map[string]any{
		{"operation": "list", "apiVersion": "v1", "kind": "ConfigMap", "namespace": "dev", "code": float64(403)},
		{"operation": "watch", "apiVersion": "v1", "kind": "ConfigMap", "namespace": "dev", "code": float64(503)},
		{"name": "observed", "uid": "watch-uid", "rv": "12", "message": "active"},
	}
	check := func(count int) {
		t.Helper()
		var raw [4096]byte
		n, err := dst.ReadAt(raw[:], 0)
		lines := bytes.Split(raw[:n], []byte{'\n'})
		if err != io.EOF || bytes.Contains(raw[:n], []byte("private")) || len(lines) != count+1 || len(lines[count]) != 0 {
			t.Errorf("expected exactly %d clean, complete records, got %d bytes", count, n)
			return
		}
		for i, line := range lines[:count] {
			var record map[string]any
			if json.Unmarshal(line, &record) != nil || !reflect.DeepEqual(record, expect[i]) {
				t.Errorf("unexpected record %d", i)
			}
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	attempts := []struct {
		rv      string
		watch   bool
		reports int
	}{
		{"0", false, 0}, {"0", false, 1}, {"10", true, 1}, {"10", false, 2}, {"11", true, 2},
	}
	var position atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		index := int(position.Add(1)) - 1
		q := r.URL.Query()
		if index >= len(attempts) || r.Method != "GET" || r.URL.Path != "/api/v1/namespaces/dev/configmaps" ||
			q.Get("sendInitialEvents") != "" || q.Get("continue") != "" || q.Get("fieldSelector") != "" || q.Get("labelSelector") != "" {
			t.Errorf("unexpected request at step %d", index)
			w.WriteHeader(400)
			return
		}
		step := attempts[index]
		check(step.reports)
		t.Logf("step %d: watch=%q resourceVersion=%q limit=%q callbacks=%d", index, q.Get("watch"), q.Get("resourceVersion"), q.Get("limit"), step.reports)
		if len(q["resourceVersion"]) != 1 || q.Get("resourceVersion") != step.rv || (step.watch && (q.Get("watch") != "true" || q.Get("allowWatchBookmarks") != "true")) ||
			(!step.watch && q.Get("watch") != "") {
			t.Errorf("incorrect request at step %d", index)
		}
		w.Header().Set("Content-Type", "application/json")
		switch index {
		case 0, 2:
			code, reason := 403, "Forbidden"
			if index == 2 {
				code, reason = 503, "ServiceUnavailable"
			}
			w.WriteHeader(code)
			fmt.Fprintf(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":%q,"code":%d,"message":"private diagnostic"}`, reason, code)
		case 1, 3:
			fmt.Fprintf(w, `{"apiVersion":"v1","kind":"ConfigMapList","metadata":{"resourceVersion":%q},"items":[]}`, attempts[index+1].rv)
		case 4:
			fmt.Fprintln(w, `{"type":"ADDED","object":{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"observed","namespace":"dev","uid":"watch-uid","resourceVersion":"12"},"data":{"message":"active","other":"private payload"}}}`)
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
			case <-ctx.Done():
			}
		}
	}))
	err = run(ctx, s.URL, dst)
	cancel()
	s.Close()
	if err != nil {
		t.Fatal(err)
	}
	if got := int(position.Load()); got != len(attempts) {
		t.Errorf("got %d requests, want %d", got, len(attempts))
	}
	check(len(expect))
}

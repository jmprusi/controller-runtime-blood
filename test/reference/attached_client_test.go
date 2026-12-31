package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// An attachment is an application-owned live client. The ordinary Go
// equivalent is explicit constructor injection into just one reconciler.
type attachedInput struct {
	Replica   string `json:"replica"`
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

type attachedRun func(context.Context, string, attachedInput) error

const attachedCollection = "/api/v1/namespaces/dev/configmaps"
const attachedDiscovery = `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","singularName":"configmap","namespaced":true,"kind":"ConfigMap","verbs":["get","list","patch"]}]}`
const attachedMessage = "desired: \u2603 \"value\""

type attachedFixture struct {
	sync.Mutex
	homeDiscovery, replicaDiscovery, lists int
	calls                                  []string
	failure                                string
	revision                               int
	message, other                         string
}

func (f *attachedFixture) serve(t *testing.T, side string) string {
	t.Helper()
	token := "local-" + side + "-fixture"
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.Lock()
		defer f.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.ProtoMajor != 2 || r.Header.Get("Authorization") != "Bearer "+token || r.URL.RawQuery != "" {
			t.Errorf("%s: wrong HTTP version, authorization, or unexpected options", side)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		remote := side == "replica"
		path := r.URL.Path
		if r.Method == "GET" && path == "/api/v1" {
			if remote {
				f.replicaDiscovery++
			} else {
				f.homeDiscovery++
			}
			_, _ = io.WriteString(w, attachedDiscovery)
			return
		}
		object := func(name string) any {
			version, message, other := "4", attachedMessage, "source-only"
			if remote {
				version, message, other = fmt.Sprint(f.revision), f.message, f.other
			}
			return map[string]any{
				"apiVersion": "v1", "kind": "ConfigMap",
				"metadata": map[string]string{"uid": side + "-" + name, "namespace": "dev", "name": name, "resourceVersion": version},
				"data":     map[string]string{"message": message, "other": other},
			}
		}
		if !remote && r.Method == "GET" && path == attachedCollection {
			f.lists++
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "ConfigMapList", "metadata": map[string]string{"resourceVersion": "5"}, "items": []any{object("ignored"), object("demo")}})
			return
		}
		if path != attachedCollection+"/demo" || (r.Method != "GET" && (!remote || r.Method != "PATCH")) {
			t.Errorf("unexpected %s %s on %s", r.Method, path, side)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.calls = append(f.calls, side+"/"+r.Method)
		if remote && r.Method == "GET" && f.failure == "read" {
			f.failure = ""
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"InternalError","code":500}`)
			return
		}
		if r.Method == "PATCH" {
			payload, err := io.ReadAll(io.LimitReader(r.Body, 4096))
			var got map[string]any
			want := map[string]any{"data": map[string]any{"message": attachedMessage}, "metadata": map[string]any{"resourceVersion": fmt.Sprint(f.revision)}}
			if err != nil || r.Header.Get("Content-Type") != "application/merge-patch+json" || json.Unmarshal(payload, &got) != nil || !reflect.DeepEqual(got, want) {
				t.Error("expected a conditional replica merge of only data.message")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			f.revision++
			if f.failure == "conflict" {
				f.failure = ""
				f.other = "concurrent edit"
				w.WriteHeader(http.StatusConflict)
				_, _ = io.WriteString(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Conflict","code":409}`)
				return
			}
			f.message = attachedMessage
		}
		_ = json.NewEncoder(w).Encode(object("demo"))
	}))
	server.EnableHTTP2 = true
	ca := warningTLS(t, server)
	t.Cleanup(server.Close)
	// Each child configuration is generated explicitly, with a different
	// loopback trust root and bearer token. No ambient kubeconfig is loaded.
	cfg := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: local
  cluster:
    server: %s
    certificate-authority-data: %s
contexts:
- name: local
  context: {cluster: local, user: worker}
current-context: local
users:
- name: worker
  user: {token: %s}
`, server.URL, base64.StdEncoding.EncodeToString(ca), token)
	file := filepath.Join(t.TempDir(), side+".yaml")
	if err := os.WriteFile(file, []byte(cfg), 0600); err != nil {
		t.Fatal(err)
	}
	return file
}

func checkAttachedClient(t *testing.T, run attachedRun) {
	t.Helper()
	const home, read, write = "home/GET", "replica/GET", "replica/PATCH"
	for _, tc := range []struct {
		name, initial, failure string
		calls                  []string
	}{
		{"changed", "old", "", []string{home, read, write, read}},
		{"converged", attachedMessage, "", []string{home, read, read}},
		{"conflict", "old", "conflict", []string{home, read, write, home, read, write, read}},
		{"read-recovery", "old", "read", []string{home, read, home, read, write, read}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			f := &attachedFixture{revision: 7, message: tc.initial, other: "replica-only", failure: tc.failure}
			source := f.serve(t, "home")
			input := attachedInput{Replica: f.serve(t, "replica"), Namespace: "dev", Name: "demo"}
			err := run(ctx, source, input)
			f.Lock()
			defer f.Unlock()
			if err != nil {
				t.Errorf("client failed: %v", err)
			}
			if f.homeDiscovery != 2 || f.replicaDiscovery != 1 || f.lists != 2 || !slices.Equal(f.calls, tc.calls) {
				t.Fatalf("discovery home/replica %d/%d, home lists %d, calls %v; want 2/1, 2, %v", f.homeDiscovery, f.replicaDiscovery, f.lists, f.calls, tc.calls)
			}
			other := "replica-only"
			if tc.failure == "conflict" {
				other = "concurrent edit"
			}
			if f.message != attachedMessage || f.failure != "" || f.other != other {
				t.Fatal("replica state did not converge")
			}
		})
	}
}

func attachedUpstreamClient(ctx context.Context, file string) (client.Client, error) {
	config, err := clientcmd.BuildConfigFromFlags("", file)
	if err != nil {
		return nil, err
	}
	config.Proxy = http.ProxyURL(nil)
	// These registrations are for a known group/version. Use the actual
	// response to bind the mapper without a cluster-wide discovery scan.
	transport, err := rest.HTTPClientFor(config)
	if err != nil {
		return nil, err
	}
	dc, err := discovery.NewDiscoveryClientForConfigAndClient(config, transport)
	if err != nil {
		return nil, err
	}
	list, err := dc.ServerResourcesForGroupVersionWithContext(ctx, "v1")
	if err != nil {
		return nil, err
	}
	gv := metav1.GroupVersionForDiscovery{GroupVersion: list.GroupVersion, Version: "v1"}
	mapper := restmapper.NewDiscoveryRESTMapper([]*restmapper.APIGroupResources{{
		Group:              metav1.APIGroup{Versions: []metav1.GroupVersionForDiscovery{gv}, PreferredVersion: gv},
		VersionedResources: map[string][]metav1.APIResource{"v1": list.APIResources},
	}})
	return client.New(config, client.Options{Mapper: mapper, HTTPClient: transport})
}

func attachedReconcile(ctx context.Context, home, replica client.Client, key client.ObjectKey) (string, error) {
	var src, dst corev1.ConfigMap
	if err := home.Get(ctx, key, &src); err != nil {
		return "", err
	}
	if err := replica.Get(ctx, key, &dst); err != nil {
		return "", err
	}
	if src.UID == "" || dst.UID == "" || src.UID == dst.UID {
		return "", errors.New("source and replica identity overlap")
	}
	message := src.Data["message"]
	if dst.Data["message"] != message {
		patch := client.MergeFromWithOptions(dst.DeepCopy(), client.MergeFromWithOptimisticLock{})
		dst.Data["message"] = message
		if err := replica.Patch(ctx, &dst, patch); err != nil {
			return "", err
		}
	}
	return message, nil
}

func TestAttachedClientUpstream(t *testing.T) {
	checkAttachedClient(t, func(ctx context.Context, source string, input attachedInput) error {
		external, err := attachedUpstreamClient(ctx, input.Replica)
		if err != nil {
			return err
		}
		key := client.ObjectKey{Namespace: input.Namespace, Name: input.Name}
		// Both registrations observe the same keys. Only the home handler
		// is given the extra dependency. Its dry-run and field owner must
		// not affect the explicitly injected external client.
		grants := map[string]client.Client{"home": external}
		var desired string
		for _, id := range []string{"observer", "home"} {
			local, err := attachedUpstreamClient(ctx, source)
			if err != nil {
				return err
			}
			local = client.WithFieldOwner(client.NewDryRunClient(local), "source-only")
			var list corev1.ConfigMapList
			if err := local.List(ctx, &list, client.InNamespace(input.Namespace)); err != nil {
				return err
			}
			found := false
			for i := range list.Items {
				if client.ObjectKeyFromObject(&list.Items[i]) != key {
					continue
				}
				found = true
				replica, granted := grants[id]
				if granted != (id == "home") {
					return errors.New("unexpected client grant")
				}
				if !granted {
					continue
				}
				desired, err = attachedReconcile(ctx, local, replica, key)
				if apierrors.IsConflict(err) || apierrors.IsInternalError(err) {
					desired, err = attachedReconcile(ctx, local, replica, key)
				}
				if err != nil {
					return err
				}
			}
			if !found {
				return errors.New("missing named source")
			}
		}
		// The application, independent of both handlers, can use the same
		// external client again after all registrations have returned.
		var after corev1.ConfigMap
		if err := external.Get(ctx, key, &after); err != nil {
			return err
		}
		if after.Data["message"] != desired {
			return errors.New("unexpected replica value after return")
		}
		return nil
	})
}

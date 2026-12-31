//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

// Only the writer is given the second client. Neither the manager's cache
// nor the observer should contact the replica. By construction this client
// belongs to the caller, so it remains usable after the manager returns.
func upstreamAttachedClient(ctx context.Context, home, replica *rest.Config, key client.ObjectKey) error {
	peer, err := client.New(replica, client.Options{})
	if err != nil {
		return err
	}
	if err := runWithAttachment(ctx, home, key, func(ctx context.Context, src client.Reader) error {
		return syncAttachedMap(ctx, src, peer, key)
	}); err != nil {
		return err
	}
	var after core.ConfigMap
	if err := peer.Get(ctx, key, &after); err != nil {
		return err
	}
	if after.Data["message"] != "desired" {
		return fmt.Errorf("post-shutdown read did not see the desired value")
	}
	return nil
}

// Start one independent observer and one worker with the supplied grant.
// Neither registration nor its manager owns the remote client or cache.
func runWithAttachment(ctx context.Context, home *rest.Config, key client.ObjectKey, granted func(context.Context, client.Reader) error) error {
	mgr, err := manager.New(home, manager.Options{
		Metrics: metrics.Options{BindAddress: "0"}, HealthProbeBindAddress: "0",
	})
	if err != nil {
		return err
	}
	parent, stop := context.WithCancel(ctx)
	defer stop()
	var finished atomic.Int32
	register := func(handle func(context.Context, client.Reader) error) error {
		return mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
			src := mgr.GetAPIReader()
			var rows core.ConfigMapList
			if err := src.List(ctx, &rows, client.InNamespace(key.Namespace)); err != nil {
				return err
			}
			found := false
			for i := range rows.Items {
				if client.ObjectKeyFromObject(&rows.Items[i]) == key {
					found = true
				}
			}
			if !found {
				return fmt.Errorf("source did not list the requested key")
			}
			if handle != nil {
				if err := handle(ctx, src); err != nil {
					return err
				}
			}
			if finished.Add(1) == 2 {
				stop()
			}
			return nil
		}))
	}
	if err := register(nil); err != nil {
		return err
	}
	if err := register(granted); err != nil {
		return err
	}
	if err := mgr.Start(parent); err != nil {
		return err
	}
	if finished.Load() != 2 {
		return fmt.Errorf("manager stopped before both readers finished")
	}
	return nil
}

func syncAttachedMap(ctx context.Context, home client.Reader, peer client.Client, key client.ObjectKey) error {
	for range 2 {
		var src, dst core.ConfigMap
		if err := home.Get(ctx, key, &src); err != nil {
			return err
		}
		if err := peer.Get(ctx, key, &dst); err != nil {
			return err
		}
		if src.UID == dst.UID {
			return fmt.Errorf("same object returned by different clusters")
		}
		if src.Data["message"] == dst.Data["message"] {
			return nil
		}
		before := dst.DeepCopy()
		dst.Data["message"] = src.Data["message"]
		if err := peer.Patch(ctx, &dst, upstreamPatch(before)); !apierrors.IsConflict(err) {
			return err
		}
	}
	return fmt.Errorf("second write still conflicted")
}

// The named client has no permission to list or watch the destination.
// A concurrent mutation forces both implementations to fetch fresh images.
func TestKubernetesAttachedClient(t *testing.T) {
	first, _ := startControlPlane(t)
	second, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			key := client.ObjectKey{Namespace: "attached-" + binary, Name: "demo"}
			ns, name := key.Namespace, key.Name
			home := createScopedOperator(t, first, ns, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list"}},
			})
			remote := createScopedOperator(t, second, ns, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{name}, Verbs: []string{"get", "patch"}},
			})
			home.awaitConfigMapAccess(t, "list", "")
			remote.awaitConfigMapAccess(t, "patch", name)
			source, target := home.admin.CoreV1().ConfigMaps(ns), remote.admin.CoreV1().ConfigMaps(ns)
			row := func(message, private string) *core.ConfigMap {
				return &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name}, Data: map[string]string{"message": message, "private": private}}
			}
			src, err := source.Create(ctx, row("desired", "local"), metav1.CreateOptions{})
			checkAPI(t, err)
			dst, err := target.Create(ctx, row("old", "remote"), metav1.CreateOptions{})
			checkAPI(t, err)
			base := "/api/v1/namespaces/" + ns + "/configmaps"
			item := base + "/" + name
			var changed, conflict atomic.Bool
			localTrace, localAPI := proxyKubeconfigHooks(t, home, true, nil, nil)
			peerTrace, peerAPI := proxyKubeconfigHooks(t, remote, true, func(r *http.Request, op string) bool {
				if op == "PATCH "+item {
					if r.URL.RawQuery != "" || r.Header.Get("Content-Type") != string(types.MergePatchType) {
						t.Error("unexpected defaults on target patch")
					}
					if changed.CompareAndSwap(false, true) {
						_, err := target.Patch(ctx, name, types.MergePatchType, []byte(`{"data":{"other":"preserve"}}`), metav1.PatchOptions{})
						if err != nil {
							t.Errorf("independent update: %v", err)
						}
					}
				}
				return false
			}, func(r *http.Response) {
				if r.Request.Method == "PATCH" && r.Request.URL.Path == item && r.StatusCode == 409 {
					conflict.Store(true)
				}
			})
			for pass, want := range []struct{ lists, reads, targetReads int }{{2, 2, 3}, {4, 3, 5}} {
				if binary == "upstream" {
					checkAPI(t, upstreamAttachedClient(ctx, localAPI, peerAPI, key))
				} else {
					input, err := json.Marshal(map[string]string{
						"namespace": ns, "name": name, "replica": filepath.Join(remote.dir, "operator.yaml"),
					})
					checkAPI(t, err)
					cmd := home.configured(ctx, binary, "--attached-client")
					cmd.Stdin = bytes.NewReader(input)
					out, err := cmd.CombinedOutput()
					if err != nil || string(bytes.TrimSpace(out)) != "ok" {
						t.Fatalf("attached client failed on pass %d (exit %v, output bytes %d)", pass, err, len(out))
					}
				}
				if !conflict.Load() || peerTrace.count("PATCH "+item) != 2 || peerTrace.count("ok PATCH "+item) != 1 {
					t.Fatal("expected a stale write, a successful retry and no subsequent writes")
				}
				if localTrace.count("GET "+base) != want.lists || localTrace.count("GET "+item) != want.reads ||
					peerTrace.count("GET "+item) != want.targetReads || peerTrace.count("GET "+base) != 0 ||
					peerTrace.count("WATCH "+base) != 0 || localTrace.count("WATCH "+base) != 0 || localTrace.count("PATCH "+item) != 0 {
					t.Fatalf("unexpected cluster reads or writes on pass %d (home lists %d, home reads %d, replica reads %d)",
						pass, localTrace.count("GET "+base), localTrace.count("GET "+item), peerTrace.count("GET "+item))
				}
				local, err := source.Get(ctx, name, metav1.GetOptions{})
				checkAPI(t, err)
				peer, err := target.Get(ctx, name, metav1.GetOptions{})
				checkAPI(t, err)
				if local.ResourceVersion != src.ResourceVersion || peer.UID != dst.UID || peer.Data["other"] != "preserve" ||
					peer.Data["private"] != "remote" || peer.Data["message"] != "desired" {
					t.Fatal("replication lost an unrelated field or changed the source")
				}
			}
		})
	}
}

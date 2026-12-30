//go:build envtest

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func listView(action string, cm *core.ConfigMap) maskedEvent {
	return maskedEvent{action, cm.Name, string(cm.UID), cm.ResourceVersion, cm.Data["stage"], cm.Data["secret"]}
}

func upstreamListView(t *testing.T, ctx context.Context, cfg *rest.Config, ns string) []maskedEvent {
	t.Helper()
	raw, err := client.NewWithWatch(cfg, client.Options{})
	checkAPI(t, err)
	view := interceptor.NewClient(raw, interceptor.Funcs{List: func(ctx context.Context, next client.WithWatch, items client.ObjectList, opts ...client.ListOption) error {
		if err := next.List(ctx, items, opts...); err != nil {
			return err
		}
		list := items.(*core.ConfigMapList)
		for i := range list.Items {
			list.Items[i].Data["secret"] = "masked"
		}
		return nil
	}})
	var result []maskedEvent
	revision, token := "", ""
	selector := client.MatchingLabels{"mask": "yes"}
	for {
		var page core.ConfigMapList
		checkAPI(t, view.List(ctx, &page, client.InNamespace(ns), selector, client.Limit(2), client.Continue(token)))
		if page.ResourceVersion == "" || revision != "" && page.ResourceVersion != revision {
			t.Fatal("collection revision changed between pages")
		}
		revision = page.ResourceVersion
		for i := range page.Items {
			result = append(result, listView("LIST", &page.Items[i]))
		}
		token = page.Continue
		if token == "" {
			break
		}
	}
	var after core.ConfigMapList
	checkAPI(t, raw.List(ctx, &after, client.InNamespace(ns), selector))
	for i := range after.Items {
		result = append(result, listView("AFTER", &after.Items[i]))
	}
	return result
}

// Change a later item between page requests. The observer sees one coherent
// transformed snapshot. A subsequent unwrapped LIST sees the new version and
// original data. The test credential may only list, never get or patch.
func TestKubernetesListTransform(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := createScopedOperator(t, cfg, "list-view-"+binary, []rbac.PolicyRule{{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"list"}}})
			c.awaitConfigMapAccess(t, "list", "")
			cms := c.admin.CoreV1().ConfigMaps(c.ns)
			var seed []*core.ConfigMap
			var want []maskedEvent
			for i := 0; i <= 5; i++ {
				match := "yes"
				if i == 0 {
					match = "no"
				}
				item, err := cms.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("row-%d", i), Labels: map[string]string{"mask": match}}, Data: map[string]string{"stage": "initial", "secret": "not-public"}}, metav1.CreateOptions{})
				checkAPI(t, err)
				if match == "yes" {
					seed = append(seed, item)
					e := listView("LIST", item)
					e.Secret = "masked"
					want = append(want, e)
				}
			}
			var limited, full atomic.Int64
			var changed atomic.Pointer[core.ConfigMap]
			path := "/api/v1/namespaces/" + c.ns + "/configmaps"
			trace, front := proxyKubeconfigIntercept(t, c, true, func(r *http.Request, op string) bool {
				if op != "GET "+path {
					return false
				}
				q := r.URL.Query()
				if q.Get("labelSelector") != "mask=yes" {
					t.Error("lost list selector")
				}
				if q.Get("limit") == "" {
					full.Add(1)
					if q.Get("continue") != "" {
						t.Error("stale continuation escaped the transform scope")
					}
					return false
				}
				n := limited.Add(1)
				if q.Get("limit") != "2" || (q.Get("continue") == "") != (n == 1) {
					t.Error("invalid page request")
				}
				if n == 2 {
					next := seed[4].DeepCopy()
					next.Data["stage"] = "changed"
					saved, err := cms.Update(ctx, next, metav1.UpdateOptions{})
					if err != nil {
						t.Errorf("mutate next page: %v", err)
					} else {
						changed.Store(saved)
					}
				}
				return false
			})
			var got []maskedEvent
			if binary == "upstream" {
				got = upstreamListView(t, ctx, front, c.ns)
			} else {
				cmd := c.configured(ctx, binary, "--list-mask")
				cmd.Stdin = strings.NewReader(c.ns)
				data, err := cmd.CombinedOutput()
				if err != nil || json.Unmarshal(data, &got) != nil {
					t.Fatalf("transformed list: %v %s", err, data)
				}
			}
			if limited.Load() != 3 || full.Load() != 1 || changed.Load() == nil || trace.count("GET "+path) != 4 {
				t.Fatalf("saw %d limited and %d complete list requests", limited.Load(), full.Load())
			}
			for i, cm := range seed {
				if i == 4 {
					cm = changed.Load()
				}
				want = append(want, listView("AFTER", cm))
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("view or identity mismatch: got %+v want %+v", got, want)
			}
		})
	}
}

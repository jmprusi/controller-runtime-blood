//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

type maskedEvent struct{ Action, Name, UID, Revision, Stage, Secret string }

func upstreamInterceptedEvents(t *testing.T, ctx context.Context, cfg *rest.Config, ns, rv string) []maskedEvent {
	t.Helper()
	raw, err := client.NewWithWatch(cfg, client.Options{})
	checkAPI(t, err)
	denied := errors.New("namespace is outside watch policy")
	api := interceptor.NewClient(raw, interceptor.Funcs{Watch: func(ctx context.Context, next client.WithWatch, list client.ObjectList, opts ...client.ListOption) (watch.Interface, error) {
		if (&client.ListOptions{}).ApplyOptions(opts).Namespace != ns {
			return nil, denied
		}
		stream, err := next.Watch(ctx, list, opts...)
		if err != nil {
			return nil, err
		}
		return watch.Filter(stream, func(e watch.Event) (watch.Event, bool) {
			if e.Type == watch.Bookmark || e.Type == watch.Error {
				return e, true
			}
			item := e.Object.(*core.ConfigMap)
			if item.Name == "skip" {
				return e, false
			}
			view := item.DeepCopy()
			view.Data["secret"] = "masked"
			e.Object = view
			return e, true
		}), nil
	}})
	if wrong, err := api.Watch(ctx, &core.ConfigMapList{}, client.InNamespace("default")); !errors.Is(err, denied) || wrong != nil {
		if wrong != nil {
			wrong.Stop()
		}
		t.Fatalf("preflight failed: %v", err)
	}
	stream, err := api.Watch(ctx, &core.ConfigMapList{}, client.InNamespace(ns), client.MatchingLabels{"watched": "yes"},
		&client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: rv}})
	checkAPI(t, err)
	defer stream.Stop()
	var result []maskedEvent
	for len(result) < 3 {
		select {
		case <-ctx.Done():
			t.Fatal("timed out waiting for intercepted events")
		case e, ok := <-stream.ResultChan():
			if !ok || e.Type == watch.Error {
				t.Fatalf("watch interrupted: %v %+v", ok, e)
			}
			if e.Type == watch.Bookmark {
				continue
			}
			obj := e.Object.(*core.ConfigMap)
			result = append(result, maskedEvent{string(e.Type), obj.Name, string(obj.UID), obj.ResourceVersion, obj.Data["stage"], obj.Data["secret"]})
		}
	}
	return result
}

// Start at a known list revision so the exact same history is available
// without sleeps, a second watcher or a side channel into the controller.
func TestKubernetesWatchInterceptor(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "watch-hook-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"watch"}},
			})
			cm := c.admin.CoreV1().ConfigMaps(c.ns)
			before, err := cm.List(ctx, metav1.ListOptions{})
			checkAPI(t, err)
			var seen, wrong atomic.Int32
			closed := make(chan struct{}, 1)
			_, front := proxyKubeconfigIntercept(t, c, true, func(r *http.Request, op string) bool {
				if strings.HasPrefix(op, "WATCH ") {
					seen.Add(1)
					q := r.URL.Query()
					if op != "WATCH /api/v1/namespaces/"+c.ns+"/configmaps" || q.Get("resourceVersion") != before.ResourceVersion || q.Get("labelSelector") != "watched=yes" {
						wrong.Add(1)
					}
					context.AfterFunc(r.Context(), func() {
						select {
						case closed <- struct{}{}:
						default:
						}
					})
				}
				return false
			})
			create := func(name, label string) *core.ConfigMap {
				t.Helper()
				item, err := cm.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"watched": label}},
					Data: map[string]string{"secret": "not-public", "stage": "one"}}, metav1.CreateOptions{})
				checkAPI(t, err)
				return item
			}
			create("unselected", "no")
			create("skip", "yes")
			original := create("visible", "yes")
			modified := original.DeepCopy()
			modified.Data["stage"] = "two"
			modified, err = cm.Update(ctx, modified, metav1.UpdateOptions{})
			checkAPI(t, err)
			checkAPI(t, cm.Delete(ctx, "visible", metav1.DeleteOptions{}))
			var got []maskedEvent
			if binary == "upstream" {
				got = upstreamInterceptedEvents(t, ctx, front, c.ns, before.ResourceVersion)
			} else {
				cmd := c.configured(ctx, binary, "--watch-mask")
				cmd.Stdin = strings.NewReader(fmt.Sprintf(`{"ns":%q,"rv":%q}`, c.ns, before.ResourceVersion))
				out, err := cmd.CombinedOutput()
				if err != nil || bytes.Contains(out, []byte("not-public")) || json.Unmarshal(out, &got) != nil {
					t.Fatalf("intercepted watch result: %v %s", err, out)
				}
			}
			select {
			case <-closed:
			case <-time.After(2 * time.Second):
				t.Fatal("upstream watch left open")
			}
			if seen.Load() != 1 || wrong.Load() != 0 || len(got) != 3 || got[2].Revision == "" || got[2].Revision == modified.ResourceVersion {
				t.Fatalf("expected one scoped watch and three events, requests=%d unexpected=%d events=%v", seen.Load(), wrong.Load(), got)
			}
			uid := string(original.UID)
			want := []maskedEvent{
				{"ADDED", "visible", uid, original.ResourceVersion, "one", "masked"},
				{"MODIFIED", "visible", uid, modified.ResourceVersion, "two", "masked"},
				{"DELETED", "visible", uid, got[2].Revision, "two", "masked"},
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("projected events %v, want %v", got, want)
			}
		})
	}
}

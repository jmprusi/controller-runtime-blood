//go:build envtest

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	ext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	extclient "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
)

// The oracle applies the same max-age policy to a real client-go deferred
// mapper. Reset is explicit on that client. Both the old and new mappings
// remain valid, so refreshing a failed lookup cannot pass this test.
func upstreamPreferredVersions(cfg *rest.Config, group string, barrier func() error) ([]string, error) {
	d, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return nil, err
	}
	mapper := restmapper.NewDeferredDiscoveryRESTMapper(memory.NewMemCacheClient(d))
	gk := schema.GroupKind{Group: group, Kind: "Widget"}
	initial, err := mapper.RESTMapping(gk)
	if err != nil {
		return nil, err
	}
	if err = barrier(); err != nil {
		return nil, err
	}
	cached, err := mapper.RESTMapping(gk)
	if err != nil || cached.Resource != initial.Resource {
		return nil, fmt.Errorf("positive mapping changed before reset: %v %v", cached, err)
	}
	mapper.Reset()
	latest, err := mapper.RESTMapping(gk)
	if err != nil {
		return nil, err
	}
	result := []string{initial.Resource.Version, latest.Resource.Version}
	all, err := mapper.RESTMappings(gk)
	if err != nil {
		return nil, err
	}
	for _, mapping := range all {
		result = append(result, mapping.Resource.Version)
	}
	return result, nil
}

func TestKubernetesDiscoveryExpiry(t *testing.T) {
	cfg, _ := startControlPlane(t)
	extapi, err := extclient.NewForConfig(cfg)
	checkAPI(t, err)
	crds := extapi.ApiextensionsV1().CustomResourceDefinitions()
	greeting, err := crds.Get(t.Context(), "greetings.lab.example", metav1.GetOptions{})
	checkAPI(t, err)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			c := provisionOperator(t, cfg, "expiry-"+binary)
			group := c.ns + ".example"
			beta := greeting.Spec.Versions[0].DeepCopy()
			beta.Name = "v1beta1"
			def, err := crds.Create(ctx, &ext.CustomResourceDefinition{
				ObjectMeta: metav1.ObjectMeta{Name: "widgets." + group},
				Spec: ext.CustomResourceDefinitionSpec{Group: group, Scope: ext.NamespaceScoped,
					Names:    ext.CustomResourceDefinitionNames{Kind: "Widget", Plural: "widgets", Singular: "widget", ListKind: "WidgetList"},
					Versions: []ext.CustomResourceDefinitionVersion{*beta}},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			waitForCRD(t, cfg, def)
			reached, updated := make(chan struct{}), make(chan struct{})
			notify := sync.OnceFunc(func() { close(reached) })
			release := sync.OnceFunc(func() { close(updated) })
			defer release()
			barrier := func() error {
				notify()
				select {
				case <-updated:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			// Hold one unrelated GET after the original mapping has been used.
			// Only this test harness can install or modify CRDs.
			checkpoint := "GET /api/v1/namespaces/" + c.ns + "/configmaps/checkpoint"
			trace, front := proxyKubeconfigIntercept(t, c, true, func(_ *http.Request, op string) bool {
				return op == checkpoint && barrier() != nil
			})
			type outcome struct {
				versions []string
				err      error
			}
			done := make(chan outcome, 1)
			go func() {
				var out outcome
				if binary == "upstream" {
					out.versions, out.err = upstreamPreferredVersions(front, group, barrier)
				} else {
					cmd := c.configured(ctx, binary, "--mapper-expiry")
					cmd.Stdin = strings.NewReader(c.ns)
					data, err := cmd.CombinedOutput()
					if err != nil {
						out.err = fmt.Errorf("mapper: %w %s", err, data)
					} else {
						out.err = json.Unmarshal(data, &out.versions)
					}
				}
				done <- out
			}()
			select {
			case <-reached:
			case out := <-done:
				t.Fatalf("mapper stopped early: %v", out.err)
			case <-ctx.Done():
				t.Fatal("waiting for first mapping")
			}
			// Keep v1beta1 served AND the storage version. Publishing v1 only
			// changes discovery preference, with no error on the older route.
			elapsed := time.NewTimer(550 * time.Millisecond)
			defer elapsed.Stop()
			def, err = crds.Get(ctx, def.Name, metav1.GetOptions{})
			checkAPI(t, err)
			stable := beta.DeepCopy()
			stable.Name = "v1"
			stable.Storage = false
			def.Spec.Versions = append(def.Spec.Versions, *stable)
			def, err = crds.Update(ctx, def, metav1.UpdateOptions{})
			checkAPI(t, err)
			waitForCRD(t, cfg, def)
			<-elapsed.C
			release()
			select {
			case out := <-done:
				checkAPI(t, out.err)
				if !slices.Equal(out.versions, []string{"v1beta1", "v1", "v1", "v1beta1"}) {
					t.Fatalf("initial, refreshed, all: %v", out.versions)
				}
			case <-ctx.Done():
				t.Fatal("waiting for refreshed mapping")
			}
			if binary == "bloodclient" {
				prefix := "GET /apis/" + group
				for op, want := range map[string]int{checkpoint: 1, prefix: 2, prefix + "/v1beta1": 2, prefix + "/v1": 1, "GET /apis": 0} {
					if n := trace.count(op); n != want {
						t.Errorf("%s count = %d, want %d", op, n, want)
					}
				}
			}
		})
	}
}

//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"sync"
	"testing"
	"time"

	ext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	extclient "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
)

type liveMapperResult struct {
	Initial, Deployment, Kind, Resource, Singular string
	Versions                                      []string
	Namespaced                                    bool
}

func upstreamLiveMapper(cfg *rest.Config, name string, afterInitial func() error) (liveMapperResult, error) {
	httpClient, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return liveMapperResult{}, err
	}
	mapper, err := apiutil.NewDynamicRESTMapper(cfg, httpClient)
	if err != nil {
		return liveMapperResult{}, err
	}
	gv := schema.GroupVersion{Group: "lab.example", Version: "v1"}
	var out liveMapperResult
	greeting, err := mapper.KindFor(gv.WithResource("greetings"))
	if err != nil {
		return out, err
	}
	out.Initial = greeting.Kind
	// Upstream loads all served groups in the first aggregated response.
	// Pause after that real read even if the apps lookup is already cached.
	if err := afterInitial(); err != nil {
		return out, err
	}
	deploy, err := mapper.ResourceFor(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployment"})
	if err != nil {
		return out, err
	}
	out.Deployment = deploy.Resource
	kind, err := mapper.KindFor(gv.WithResource(name))
	if err != nil {
		return out, err
	}
	out.Kind = kind.Kind
	plural, err := mapper.ResourceFor(gv.WithResource(name))
	if err != nil {
		return out, err
	}
	out.Resource = plural.Resource
	out.Singular, err = mapper.ResourceSingularizer(plural.Resource)
	if err != nil {
		return out, err
	}
	// Pin and populate both versions before asking for the cached set.
	beta, err := mapper.KindFor(schema.GroupVersionResource{Group: gv.Group, Version: "v1beta1", Resource: name})
	if err != nil || beta.Kind != kind.Kind {
		return out, fmt.Errorf("beta lookup yielded %v: %v", beta, err)
	}
	found, err := mapper.RESTMappings(kind.GroupKind(), "v1", "v1beta1")
	if err != nil {
		return out, err
	}
	for _, m := range found {
		if m.Resource.Resource != out.Resource {
			return out, fmt.Errorf("unexpected mapping for %s", m.GroupVersionKind)
		}
		out.Versions = append(out.Versions, m.GroupVersionKind.Version)
		out.Namespaced = m.Scope.Name() == meta.RESTScopeNameNamespace
	}
	return out, nil
}

// Force a real discovery miss on a client that has already indexed this
// group. No CRD read or write is authorized for the process under test.
func TestKubernetesMapperRefresh(t *testing.T) {
	cfg, _ := startControlPlane(t)
	api, err := extclient.NewForConfig(cfg)
	checkAPI(t, err)
	crds := api.ApiextensionsV1().CustomResourceDefinitions()
	greeting, err := crds.Get(t.Context(), "greetings.lab.example", metav1.GetOptions{})
	checkAPI(t, err)
	for _, tc := range []struct{ binary, kind, singular, plural string }{
		{"upstream", "Person", "person", "people"}, {"bloodclient", "Mouse", "mouse", "mice"},
	} {
		t.Run(tc.binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := provisionOperator(t, cfg, "refresh-"+tc.binary)
			ready, installed := make(chan struct{}), make(chan struct{})
			notify := sync.OnceFunc(func() { close(ready) })
			release := sync.OnceFunc(func() { close(installed) })
			afterInitial := func() error {
				notify()
				select {
				case <-installed:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			trace, front := proxyKubeconfigIntercept(t, c, true, func(r *http.Request, op string) bool {
				// Native discovery is targeted, so this independent lookup
				// occurs between the initial hit and reverse lookup miss.
				if op == "GET /apis/apps/v1" {
					return afterInitial() != nil
				}
				return false
			})
			type outcome struct {
				result liveMapperResult
				err    error
			}
			done := make(chan outcome, 1)
			go func() {
				if tc.binary == "upstream" {
					obj, err := upstreamLiveMapper(front, tc.singular, afterInitial)
					done <- outcome{obj, err}
					return
				}
				cmd := c.configured(ctx, tc.binary, "--mapper-refresh")
				cmd.Stdin = bytes.NewBufferString(tc.singular)
				data, err := cmd.CombinedOutput()
				var obj liveMapperResult
				if err != nil {
					err = fmt.Errorf("native mapper: %w %s", err, data)
				} else {
					err = json.Unmarshal(data, &obj)
				}
				done <- outcome{obj, err}
			}()
			defer release()
			select {
			case <-ready:
			case result := <-done:
				trace.Lock()
				defer trace.Unlock()
				t.Fatalf("mapper stopped before installation: %v, trace=%v", result.err, trace.counts)
			case <-ctx.Done():
				t.Fatal("waiting for initial mapping")
			}
			aggregated := trace.count("GET /apis") == 1
			if (trace.count("GET /apis/lab.example/v1") == 1) == aggregated {
				t.Fatal("expected exactly one initial discovery path")
			}
			if aggregated != (tc.binary == "upstream") {
				t.Fatalf("unexpected aggregated discovery=%t", aggregated)
			}
			stable := greeting.Spec.Versions[0].DeepCopy()
			stable.Name = "v1"
			stable.Storage = true
			beta := stable.DeepCopy()
			beta.Name = "v1beta1"
			beta.Storage = false
			def, err := crds.Create(ctx, &ext.CustomResourceDefinition{
				ObjectMeta: metav1.ObjectMeta{Name: tc.plural + ".lab.example"},
				Spec: ext.CustomResourceDefinitionSpec{Group: "lab.example", Scope: ext.ClusterScoped,
					Names:    ext.CustomResourceDefinitionNames{Kind: tc.kind, Plural: tc.plural, Singular: tc.singular, ListKind: tc.kind + "List"},
					Versions: []ext.CustomResourceDefinitionVersion{*stable, *beta}},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			waitForCRD(t, cfg, def)
			release()
			var got outcome
			select {
			case got = <-done:
			case <-ctx.Done():
				t.Fatal("waiting for reverse mapping")
			}
			checkAPI(t, got.err)
			want := liveMapperResult{Initial: "Greeting", Deployment: "deployments", Kind: tc.kind, Resource: tc.plural, Singular: tc.singular, Versions: []string{"v1", "v1beta1"}}
			if !reflect.DeepEqual(got.result, want) {
				t.Fatalf("got %+v, want %+v", got.result, want)
			}
			trace.require(t, "GET /apis/lab.example/v1beta1")
			wantCalls := 2
			if aggregated {
				wantCalls = 1
				trace.require(t, "GET /api", "GET /apis")
			} else {
				trace.require(t, "GET /apis/apps/v1")
			}
			if n := trace.count("GET /apis/lab.example/v1"); n != wantCalls {
				t.Fatalf("expected one cache miss refresh, got %d calls", n)
			}
			if !aggregated && trace.count("GET /apis") != 0 {
				t.Fatal("unexpected unrelated group discovery")
			}
		})
	}
}

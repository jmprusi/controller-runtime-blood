//go:build envtest

package integration

import (
	"context"
	"encoding/json"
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

func TestKubernetesRESTMapping(t *testing.T) {
	cfg, _ := startControlPlane(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	// The preferred group version serves Greeting. Person is present
	// only in the second version, has an irregular plural and is global.
	api, err := extclient.NewForConfig(cfg)
	checkAPI(t, err)
	crds := api.ApiextensionsV1().CustomResourceDefinitions()
	original, err := crds.Get(ctx, "greetings.lab.example", metav1.GetOptions{})
	checkAPI(t, err)
	old := original.Spec.Versions[0].DeepCopy()
	old.Name = "v1beta1"
	person, err := crds.Create(ctx, &ext.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "people.lab.example"},
		Spec: ext.CustomResourceDefinitionSpec{
			Group: "lab.example", Scope: ext.ClusterScoped,
			Names:    ext.CustomResourceDefinitionNames{Kind: "Person", Plural: "people", Singular: "person", ListKind: "PersonList"},
			Versions: []ext.CustomResourceDefinitionVersion{*old},
		},
	}, metav1.CreateOptions{})
	checkAPI(t, err)
	waitForCRD(t, cfg, person)
	c := provisionOperator(t, cfg, "test-resolve")
	httpClient, err := rest.HTTPClientFor(c.cfg)
	checkAPI(t, err)
	mapper, err := apiutil.NewDynamicRESTMapper(c.cfg, httpClient)
	checkAPI(t, err)
	type mapping struct {
		APIVersion string `json:"apiVersion"`
		Kind       string `json:"kind"`
		Group      string `json:"group"`
		Version    string `json:"version"`
		Resource   string `json:"resource"`
		Namespaced bool   `json:"namespaced"`
	}
	for _, tc := range []struct{ group, kind, version string }{
		{"", "Node", ""}, {"", "ConfigMap", "v1"},
		{"apps", "StatefulSet", ""}, {"batch", "Job", "v1"},
		{"rbac.authorization.k8s.io", "ClusterRole", ""},
		{"lab.example", "Greeting", ""}, {"lab.example", "Person", ""}, {"lab.example", "Person", "v1beta1"},
	} {
		group := tc.group
		if group == "" {
			group = "-"
		}
		args := []string{"client", "in-cluster", "resolve", group, tc.kind}
		var versions []string
		if tc.version != "" {
			versions = append(versions, tc.version)
			args = append(args, "--api-version="+schema.GroupVersion{Group: tc.group, Version: tc.version}.String())
		}
		m, err := mapper.RESTMapping(schema.GroupKind{Group: tc.group, Kind: tc.kind}, versions...)
		checkAPI(t, err)
		want := mapping{APIVersion: m.GroupVersionKind.GroupVersion().String(), Kind: m.GroupVersionKind.Kind,
			Group: m.Resource.Group, Version: m.Resource.Version, Resource: m.Resource.Resource, Namespaced: m.Scope.Name() == meta.RESTScopeNameNamespace}
		for _, bin := range []string{"reference", controllerLab} {
			t.Run(bin+"-"+tc.kind+"-"+tc.version, func(t *testing.T) {
				out, err := c.command(ctx, bin, args...).CombinedOutput()
				var got mapping
				if err != nil || json.Unmarshal(out, &got) != nil || got != want {
					t.Fatalf("%s: got %s (%v), upstream mapping %+v", bin, out, err, want)
				}
			})
		}
	}
	// Supplying a version is an explicit pin, even if the group has
	// another version that contains this kind.
	for _, bin := range []string{"reference", controllerLab} {
		if out, err := c.command(ctx, bin, "client", "in-cluster", "resolve", "lab.example", "Person", "--api-version=lab.example/v1").CombinedOutput(); err == nil {
			t.Fatalf("%s resolved a nonexistent version: %s", bin, out)
		}
	}
}

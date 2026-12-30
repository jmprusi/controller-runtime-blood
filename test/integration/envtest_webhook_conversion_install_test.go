//go:build envtest

package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	ext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

const fixtureConversionCRD = `apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: examples.lab.example
spec:
  group: lab.example
  names:
    kind: Example
    plural: examples
  scope: Namespaced
  versions:
  - name: v1
    served: true
    storage: true
    schema:
      openAPIV3Schema:
        type: object
        properties:
          spec:
            type: object
            required: [message]
            properties:
              message: {type: string}
  - name: v1beta1
    served: true
    storage: false
    schema:
      openAPIV3Schema:
        type: object
        properties:
          spec:
            type: object
            required: [text]
            properties:
              text: {type: string}
`

func fixtureConversion(w http.ResponseWriter, r *http.Request) {
	var review ext.ConversionReview
	if r.Method != "POST" || r.URL.Path != "/convert" || json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&review) != nil || review.Request == nil {
		http.Error(w, "invalid review", 400)
		return
	}
	request := review.Request
	response := &ext.ConversionResponse{UID: request.UID, Result: metav1.Status{Status: metav1.StatusSuccess}}
	for _, obj := range request.Objects {
		var converted unstructured.Unstructured
		if err := json.Unmarshal(obj.Raw, &converted); err != nil {
			http.Error(w, "malformed example", 400)
			return
		}
		from, to := "text", "message"
		if request.DesiredAPIVersion == "lab.example/v1beta1" {
			from, to = to, from
		}
		value, has, err := unstructured.NestedString(converted.Object, "spec", from)
		if err != nil || !has {
			http.Error(w, "missing field", 400)
			return
		}
		converted.SetAPIVersion(request.DesiredAPIVersion)
		converted.Object["spec"] = map[string]any{to: value}
		response.ConvertedObjects = append(response.ConvertedObjects, runtime.RawExtension{Object: &converted})
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(ext.ConversionReview{TypeMeta: review.TypeMeta, Response: response})
}

func TestKubernetesEnvtestConversionInstall(t *testing.T) {
	cfg, _ := startDisposableAPI(t, nil)
	opts := envtest.WebhookInstallOptions{LocalServingHost: "127.0.0.1", IgnoreSchemeConvertible: true}
	t.Cleanup(func() { checkAPI(t, opts.Cleanup()) })
	checkAPI(t, opts.PrepWithoutInstalling())
	serveFixtureWebhooks(t, opts, http.HandlerFunc(fixtureConversion))
	path := filepath.Join(t.TempDir(), "example.yaml")
	checkAPI(t, os.WriteFile(path, []byte(fixtureConversionCRD), 0600))
	installed, err := envtest.InstallCRDs(cfg, envtest.CRDInstallOptions{Paths: []string{path}, ErrorIfPathMissing: true, WebhookOptions: opts})
	checkAPI(t, err)
	if len(installed) != 1 || installed[0].Spec.Conversion == nil || installed[0].Spec.Conversion.Webhook == nil {
		t.Fatal("missing conversion")
	}
	hook := installed[0].Spec.Conversion.Webhook
	target := hook.ClientConfig
	if installed[0].Spec.Conversion.Strategy != ext.WebhookConverter || len(hook.ConversionReviewVersions) < 1 || hook.ConversionReviewVersions[0] != "v1" ||
		target == nil || target.Service != nil || target.URL == nil || *target.URL != fmt.Sprintf("https://127.0.0.1:%d/convert", opts.LocalServingPort) || !bytes.Equal(target.CABundle, opts.LocalServingCAData) {
		t.Fatal("wrong conversion strategy, trust or URL")
	}
	client, err := dynamic.NewForConfig(cfg)
	checkAPI(t, err)
	resource := func(version string) dynamic.ResourceInterface {
		return client.Resource(schema.GroupVersionResource{Group: "lab.example", Version: version, Resource: "examples"}).Namespace("default")
	}
	input := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "lab.example/v1beta1", "kind": "Example", "metadata": map[string]any{"name": "check"}, "spec": map[string]any{"text": "converted"},
	}}
	saved, err := resource("v1beta1").Create(t.Context(), input, metav1.CreateOptions{})
	checkAPI(t, err)
	for version, field := range map[string]string{"v1": "message", "v1beta1": "text"} {
		got, err := resource(version).Get(t.Context(), "check", metav1.GetOptions{})
		checkAPI(t, err)
		spec, _, err := unstructured.NestedMap(got.Object, "spec")
		checkAPI(t, err)
		if got.GetAPIVersion() != "lab.example/"+version || got.GetUID() == "" || got.GetUID() != saved.GetUID() || len(spec) != 1 || spec[field] != "converted" {
			t.Fatalf("incorrect %s conversion", version)
		}
	}
}

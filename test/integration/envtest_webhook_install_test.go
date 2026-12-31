//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	admission "k8s.io/api/admission/v1"
	registration "k8s.io/api/admissionregistration/v1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

const fixtureWebhookManifest = `apiVersion: admissionregistration.k8s.io/v1
kind: %[1]sWebhookConfiguration
metadata:
  name: %[2]s-fixture
webhooks:
- name: %[2]s.lab.example
  sideEffects: None
  admissionReviewVersions: ["v1"]
  failurePolicy: Fail
  timeoutSeconds: 2
  objectSelector:
    matchLabels:
      fixture: review
  clientConfig:
    service:
      namespace: default
      name: fixture
      path: %[2]s-fixture
  rules:
  - apiGroups: [""]
    apiVersions: ["v1"]
    operations: ["CREATE"]
    resources: ["configmaps"]
`

func fixtureReview(w http.ResponseWriter, r *http.Request) {
	var review admission.AdmissionReview
	var item core.ConfigMap
	if r.Method != "POST" || json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&review) != nil ||
		review.Request == nil || json.Unmarshal(review.Request.Object.Raw, &item) != nil || item.Labels["fixture"] != "review" {
		http.Error(w, "invalid review", http.StatusBadRequest)
		return
	}
	res := &admission.AdmissionResponse{UID: review.Request.UID, Allowed: true}
	switch r.URL.Path {
	case "/mutate-fixture":
		patchType := admission.PatchTypeJSONPatch
		res.PatchType = &patchType
		res.Patch = []byte(`[{"op":"add","path":"/metadata/annotations","value":{"lab.example/accepted":"yes"}}]`)
	case "/validate-fixture":
		if item.Data["value"] == "reject" {
			res.Allowed = false
			res.Result = &metav1.Status{Code: 422, Status: "Failure", Reason: metav1.StatusReasonInvalid, Message: "fixture denied"}
		}
	default:
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(admission.AdmissionReview{TypeMeta: review.TypeMeta, Response: res})
}

// Wait for both admission caches, not just the presence of the objects.
// Both successful and denied probes are dry runs with the same name.
func TestKubernetesEnvtestWebhookInstall(t *testing.T) {
	exerciseWebhookInstallation(t, false)
}

func TestKubernetesEnvtestInlineWebhookInstall(t *testing.T) {
	exerciseWebhookInstallation(t, true)
}

func exerciseWebhookInstallation(t *testing.T, inline bool) {
	t.Helper()
	cfg, _ := startDisposableAPI(t, nil)
	dir := t.TempDir()
	opts := envtest.WebhookInstallOptions{LocalServingHost: "127.0.0.1", Paths: []string{filepath.Join(dir, "missing"), dir}, IgnoreErrorIfPathMissing: true}
	raw := fmt.Sprintf(fixtureWebhookManifest, "Validating", "validate")
	mutation := fmt.Sprintf(fixtureWebhookManifest, "Mutating", "mutate")
	if inline {
		var item registration.MutatingWebhookConfiguration
		checkAPI(t, yaml.NewYAMLOrJSONDecoder(strings.NewReader(mutation), 4096).Decode(&item))
		opts.MutatingWebhooks = []*registration.MutatingWebhookConfiguration{&item}
	} else {
		raw += "---\n" + mutation
	}
	checkAPI(t, os.WriteFile(filepath.Join(dir, "fixtures.yaml"), []byte(raw), 0600))
	checkAPI(t, os.WriteFile(filepath.Join(dir, "ignored.txt"), []byte("malformed: ["), 0600))
	t.Cleanup(func() { checkAPI(t, opts.Cleanup()) })
	checkAPI(t, opts.PrepWithoutInstalling())
	if len(opts.ValidatingWebhooks) != 1 || len(opts.MutatingWebhooks) != 1 || len(opts.LocalServingCAData) == 0 {
		t.Fatal("missing webhook definitions or CA")
	}
	addr := fmt.Sprintf("127.0.0.1:%d", opts.LocalServingPort)
	checkTarget := func(c registration.WebhookClientConfig, path string) {
		t.Helper()
		if c.Service != nil || c.URL == nil || *c.URL != "https://"+addr+path || !bytes.Equal(c.CABundle, opts.LocalServingCAData) {
			t.Fatal("webhook target did not use the generated certificate and local endpoint")
		}
	}
	checkTarget(opts.MutatingWebhooks[0].Webhooks[0].ClientConfig, "/mutate-fixture")
	checkTarget(opts.ValidatingWebhooks[0].Webhooks[0].ClientConfig, "/validate-fixture")
	serveFixtureWebhooks(t, opts, http.HandlerFunc(fixtureReview))
	checkAPI(t, opts.Install(cfg))
	mutating, validating := opts.MutatingWebhooks[0], opts.ValidatingWebhooks[0]
	muid, vuid := mutating.UID, validating.UID
	mutating.Labels = map[string]string{"revision": "second"}
	checkAPI(t, opts.Install(cfg))
	if muid == "" || vuid == "" || mutating.UID != muid || validating.UID != vuid {
		t.Fatal("webhook update replaced an existing configuration")
	}
	client, err := kubernetes.NewForConfig(cfg)
	checkAPI(t, err)
	stored, err := client.AdmissionregistrationV1().MutatingWebhookConfigurations().Get(t.Context(), mutating.Name, metav1.GetOptions{})
	checkAPI(t, err)
	if stored.Labels["revision"] != "second" {
		t.Fatal("mutating webhook was not updated")
	}
	checkTarget(stored.Webhooks[0].ClientConfig, "/mutate-fixture")
	cms := client.CoreV1().ConfigMaps("default")
	create := func(ctx context.Context, value string) (*core.ConfigMap, error) {
		obj := &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "fixture-review", Labels: map[string]string{"fixture": "review"}}, Data: map[string]string{"value": value}}
		return cms.Create(ctx, obj, metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
	}
	checkAPI(t, wait.PollUntilContextTimeout(t.Context(), 100*time.Millisecond, 10*time.Second, true, func(ctx context.Context) (bool, error) {
		allowed, err := create(ctx, "good")
		if err != nil {
			return false, err
		}
		if allowed.Annotations["lab.example/accepted"] != "yes" {
			return false, nil
		}
		_, err = create(ctx, "reject")
		if err == nil {
			return false, nil
		}
		if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "fixture denied") {
			return false, err
		}
		return true, nil
	}))
	if _, err := cms.Get(t.Context(), "fixture-review", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("dry run persisted: %v", err)
	}
}

func serveFixtureWebhooks(t *testing.T, opts envtest.WebhookInstallOptions, handler http.Handler) {
	t.Helper()
	addr := fmt.Sprintf("127.0.0.1:%d", opts.LocalServingPort)
	listener, err := net.Listen("tcp4", addr)
	checkAPI(t, err)
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 2 * time.Second}
	done := make(chan error, 1)
	go func() {
		done <- server.ServeTLS(listener, filepath.Join(opts.LocalServingCertDir, "tls.crt"), filepath.Join(opts.LocalServingCertDir, "tls.key"))
	}()
	t.Cleanup(func() {
		_ = server.Close()
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("webhook server: %v", err)
		}
	})
}

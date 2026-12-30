//go:build envtest

package integration

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	admission "k8s.io/api/admissionregistration/v1"
	ext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	extclient "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func startWebhook(t *testing.T, binary string, opts envtest.WebhookInstallOptions, c *testCluster, extra ...string) string {
	t.Helper()
	return startWebhookWithOutput(t, binary, opts, c, nil, extra...)
}

// Inspect process output only after the child and its log writer have exited.
func startWebhookWithOutput(t *testing.T, binary string, opts envtest.WebhookInstallOptions, c *testCluster, check func([]byte), extra ...string) string {
	t.Helper()
	address := fmt.Sprintf("%s:%d", opts.LocalServingHost, opts.LocalServingPort)
	base := "https://" + address
	// testing cancels t.Context before running cleanups. Leave the child
	// alive for the SIGTERM check, with a hard timeout as a fallback.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	certFile := "--tls-cert-file=" + filepath.Join(opts.LocalServingCertDir, "tls.crt")
	keyFile := "--tls-key-file=" + filepath.Join(opts.LocalServingCertDir, "tls.key")
	var cmd *exec.Cmd
	if c == nil {
		cmd = exec.CommandContext(ctx, "../../.build/"+binary, "webhook", address, certFile, keyFile)
		cmd.Env = []string{"PATH="}
	} else {
		args := []string{"kubeconfig", c.ns, "--watch", "--conditions", "--workers=2", "--webhook-bind-address=" + address, certFile, keyFile}
		if binary != "greeting" {
			args = append([]string{"operator"}, args...)
		}
		cmd = c.configured(ctx, binary, args...)
	}
	cmd.Args = append(cmd.Args, extra...)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	checkAPI(t, cmd.Start())
	exit := make(chan error, 1)
	go func() { exit <- cmd.Wait() }()
	stopped := false
	t.Cleanup(func() {
		if stopped {
			return
		}
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case err := <-exit:
			if err != nil && !t.Failed() {
				t.Errorf("%s webhook shutdown: %v %s", binary, err, out.String())
			} else if err == nil && !t.Failed() && check != nil {
				check(out.Bytes())
			}
		case <-time.After(5 * time.Second):
			cancel()
			<-exit
			t.Errorf("%s webhook shutdown timed out: %s", binary, out.String())
		}
	})
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(opts.LocalServingCAData) {
		t.Fatal("missing webhook CA")
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}}, Timeout: time.Second}
	defer client.CloseIdleConnections()
	deadline := time.Now().Add(6 * time.Second)
	for {
		r, err := client.Get(base + "/healthz")
		if err == nil {
			_, _ = io.Copy(io.Discard, r.Body)
			r.Body.Close()
			if r.StatusCode == 200 {
				return base
			}
			t.Fatalf("webhook health returned %d", r.StatusCode)
		}
		if time.Now().After(deadline) {
			t.Fatalf("webhook did not start: %v", err)
		}
		select {
		case e := <-exit:
			stopped = true
			t.Fatalf("webhook stopped: %v %s", e, out.String())
		case <-time.After(40 * time.Millisecond):
		}
	}
}

// Exercise the wire format chosen by the actual kube-apiserver. The
// admission webhooks target the storage version, conversion is bidirectional.
func installGreetingHooks(t *testing.T, cfg *rest.Config, base string, opts envtest.WebhookInstallOptions) {
	t.Helper()
	mutate, validate, convert := base+"/mutate-greetings", base+"/validate-greetings", base+"/convert-greetings"
	sideEffects := admission.SideEffectClassNone
	match := admission.Equivalent
	timeout := int32(3)
	rules := []admission.RuleWithOperations{{
		Operations: []admission.OperationType{admission.Create, admission.Update},
		Rule:       admission.Rule{APIGroups: []string{"lab.example"}, APIVersions: []string{"v1"}, Resources: []string{"greetings"}},
	}}
	opts.MutatingWebhooks = []*admission.MutatingWebhookConfiguration{{
		ObjectMeta: metav1.ObjectMeta{Name: "default-greetings.lab.example"},
		Webhooks: []admission.MutatingWebhook{{
			Name: "default-greetings.lab.example", AdmissionReviewVersions: []string{"v1"}, Rules: rules, SideEffects: &sideEffects,
			TimeoutSeconds: &timeout, MatchPolicy: &match,
			ClientConfig: admission.WebhookClientConfig{URL: &mutate, CABundle: opts.LocalServingCAData},
		}},
	}}
	opts.ValidatingWebhooks = []*admission.ValidatingWebhookConfiguration{{
		ObjectMeta: metav1.ObjectMeta{Name: "check-greetings.lab.example"},
		Webhooks: []admission.ValidatingWebhook{{
			Name: "check-greetings.lab.example", AdmissionReviewVersions: []string{"v1"}, Rules: rules, SideEffects: &sideEffects,
			TimeoutSeconds: &timeout, MatchPolicy: &match,
			ClientConfig: admission.WebhookClientConfig{URL: &validate, CABundle: opts.LocalServingCAData},
		}},
	}}
	checkAPI(t, opts.Install(cfg))
	api, err := extclient.NewForConfig(cfg)
	checkAPI(t, err)
	crds := api.ApiextensionsV1().CustomResourceDefinitions()
	crd, err := crds.Get(t.Context(), "greetings.lab.example", metav1.GetOptions{})
	checkAPI(t, err)
	for _, spoke := range []struct{ version, key string }{{"v1beta1", "text"}, {"v1alpha1", "greeting"}} {
		v := crd.Spec.Versions[0].DeepCopy()
		v.Name, v.Storage = spoke.version, false
		v.Schema.OpenAPIV3Schema.Properties["spec"] = ext.JSONSchemaProps{
			Type: "object", Required: []string{spoke.key}, Properties: map[string]ext.JSONSchemaProps{spoke.key: {Type: "string"}},
		}
		crd.Spec.Versions = append(crd.Spec.Versions, *v)
	}
	crd.Spec.Conversion = &ext.CustomResourceConversion{Strategy: ext.WebhookConverter, Webhook: &ext.WebhookConversion{
		ConversionReviewVersions: []string{"v1"},
		ClientConfig:             &ext.WebhookClientConfig{URL: &convert, CABundle: opts.LocalServingCAData},
	}}
	crd, err = crds.Update(t.Context(), crd, metav1.UpdateOptions{})
	checkAPI(t, err)
	waitForCRD(t, cfg, crd)
}

type webhookMode struct {
	binary   string
	together bool
}

var webhookModes = []webhookMode{
	{"reference", false}, {controllerLab, false}, {"reference", true}, {controllerLab, true}, {"greeting", true},
}

func (m webhookMode) label() string {
	if m.together {
		return m.binary + "-operator"
	}
	return m.binary
}

// The API server observes the two configurations independently. Wait for
// propagation at startup only. Later probes must succeed on the first attempt.
func checkGreetingAdmission(t *testing.T, ctx context.Context, api dynamic.ResourceInterface, obj *unstructured.Unstructured, phase string, startup bool) {
	t.Helper()
	invalid := obj.DeepCopy()
	checkAPI(t, unstructured.SetNestedField(invalid.Object, "  ", "spec", "message"))
	dry := metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}}
	deadline := time.Now().Add(8 * time.Second)
	for {
		created, err := api.Create(ctx, obj, dry)
		_, denied := api.Create(ctx, invalid, dry)
		var message string
		if err == nil {
			message, _, _ = unstructured.NestedString(created.Object, "spec", "message")
		}
		if message == "Hello" && apierrors.IsInvalid(denied) && strings.Contains(denied.Error(), "check-greetings.lab.example") {
			return
		}
		if !startup || ctx.Err() != nil || time.Now().After(deadline) {
			t.Fatalf("%s: admission default=%q err=%v validation=%v", phase, message, err, denied)
		}
		time.Sleep(60 * time.Millisecond)
	}
}

func TestKubernetesWebhooks(t *testing.T) {
	for _, mode := range webhookModes {
		t.Run(mode.label(), func(t *testing.T) {
			cfg, opts := startControlPlane(t)
			var c *testCluster
			if mode.together {
				c = provisionOperator(t, cfg, "webhook-worker")
			}
			base := startWebhook(t, mode.binary, opts, c)
			installGreetingHooks(t, cfg, base, opts)
			client, err := dynamic.NewForConfig(cfg)
			checkAPI(t, err)
			clients := func(version string) dynamic.ResourceInterface {
				return client.Resource(schema.GroupVersionResource{Group: "lab.example", Version: version, Resource: "greetings"}).Namespace("default")
			}
			v1, beta := clients("v1"), clients("v1beta1")
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			const name = "admission"
			obj := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "lab.example/v1", "kind": "Greeting",
				"metadata": map[string]any{"name": name, "namespace": "default", "labels": map[string]any{"retain": "value"}},
				"spec":     map[string]any{},
			}}
			checkGreetingAdmission(t, ctx, v1, obj, "initial", true)
			root, err := v1.Create(ctx, obj, metav1.CreateOptions{})
			checkAPI(t, err)
			if msg, _, _ := unstructured.NestedString(root.Object, "spec", "message"); msg != "Hello" {
				t.Fatalf("defaulted message=%q", msg)
			}
			checkAPI(t, unstructured.SetNestedField(root.Object, "  ", "spec", "message"))
			_, err = v1.Update(ctx, root, metav1.UpdateOptions{})
			if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "check-greetings.lab.example") {
				t.Fatalf("expected 422 validating webhook rejection, got %v", err)
			}
			old, err := beta.Get(ctx, name, metav1.GetOptions{})
			checkAPI(t, err)
			if text, _, _ := unstructured.NestedString(old.Object, "spec", "text"); text != "Hello" ||
				old.GetUID() != root.GetUID() || old.GetLabels()["retain"] != "value" || old.GetAPIVersion() != "lab.example/v1beta1" {
				t.Fatalf("bad beta conversion: %v", old)
			}
			checkAPI(t, unstructured.SetNestedField(old.Object, "   ", "spec", "text"))
			_, err = beta.Update(ctx, old, metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}})
			if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "check-greetings.lab.example") {
				t.Fatalf("beta conversion bypassed the validating webhook: %v", err)
			}
			checkAPI(t, unstructured.SetNestedField(old.Object, "converted value", "spec", "text"))
			_, err = beta.Update(ctx, old, metav1.UpdateOptions{})
			checkAPI(t, err)
			current, err := v1.Get(ctx, name, metav1.GetOptions{})
			checkAPI(t, err)
			if msg, _, _ := unstructured.NestedString(current.Object, "spec", "message"); msg != "converted value" || current.GetUID() != root.GetUID() {
				t.Fatalf("bad storage conversion: %v", current)
			}
			alpha := clients("v1alpha1")
			early, err := alpha.Get(ctx, name, metav1.GetOptions{})
			checkAPI(t, err)
			if val, _, _ := unstructured.NestedString(early.Object, "spec", "greeting"); val != "converted value" || early.GetUID() != root.GetUID() {
				t.Fatalf("bad alpha read after beta write: %v", early)
			}
			checkAPI(t, unstructured.SetNestedField(early.Object, "sent through the hub", "spec", "greeting"))
			_, err = alpha.Update(ctx, early, metav1.UpdateOptions{})
			checkAPI(t, err)
			items, err := beta.List(ctx, metav1.ListOptions{})
			checkAPI(t, err)
			if len(items.Items) != 1 || items.Items[0].GetUID() != root.GetUID() || items.Items[0].GetLabels()["retain"] != "value" {
				t.Fatalf("bad beta list after alpha update: %v", items)
			}
			if text, _, _ := unstructured.NestedString(items.Items[0].Object, "spec", "text"); text != "sent through the hub" {
				t.Fatalf("lost an alpha write during conversion: %v", items)
			}
			if c != nil {
				c.testAdmissionAndReconcile(t, ctx, client)
			}
		})
	}
}

// Exercise recursive traffic. A finalizer PATCH issued by the worker itself
// passes back through both webhooks in the same process, then a beta-version
// write goes through conversion before the worker sees the new spec.
func (c *testCluster) testAdmissionAndReconcile(t *testing.T, ctx context.Context, client dynamic.Interface) {
	t.Helper()
	const name = "process"
	root, err := c.greetings.Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "lab.example/v1", "kind": "Greeting",
		"metadata": map[string]any{"name": name, "namespace": c.ns}, "spec": map[string]any{},
	}}, metav1.CreateOptions{})
	checkAPI(t, err)
	configs := c.admin.CoreV1().ConfigMaps(c.ns)
	check := func(want string) {
		t.Helper()
		deadline := time.Now().Add(6 * time.Second)
		for {
			active, err := c.greetings.Get(ctx, name, metav1.GetOptions{})
			checkAPI(t, err)
			ready, _, err := unstructured.NestedBool(active.Object, "status", "ready")
			checkAPI(t, err)
			gen, _, err := unstructured.NestedInt64(active.Object, "status", "observedGeneration")
			checkAPI(t, err)
			child, err := configs.Get(ctx, name, metav1.GetOptions{})
			if err == nil && ready && gen == active.GetGeneration() && child.Data["message"] == want && metav1.IsControlledBy(child, root) {
				return
			}
			if err != nil && !apierrors.IsNotFound(err) {
				t.Fatal(err)
			}
			if ctx.Err() != nil || time.Now().After(deadline) {
				t.Fatalf("expected child message %q, got %v (err %v), root %v", want, child, err, active)
			}
			time.Sleep(35 * time.Millisecond)
		}
	}
	check("Hello")
	beta := client.Resource(schema.GroupVersionResource{Group: "lab.example", Version: "v1beta1", Resource: "greetings"}).Namespace(c.ns)
	_, err = beta.Patch(ctx, name, types.MergePatchType, []byte(`{"spec":{"text":"converted in process"}}`), metav1.PatchOptions{})
	checkAPI(t, err)
	check("converted in process")
}

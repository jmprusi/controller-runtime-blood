//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	admission "k8s.io/api/admissionregistration/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

type admissionWarnings struct {
	sync.Mutex
	entries []string
}

func (w *admissionWarnings) HandleWarningHeaderWithContext(_ context.Context, code int, _ string, message string) {
	w.Lock()
	defer w.Unlock()
	if code == 299 {
		w.entries = append(w.entries, message)
	}
}
func (w *admissionWarnings) take() []string {
	w.Lock()
	defer w.Unlock()
	entries := w.entries
	w.entries = nil
	return entries
}

// Check the actual kube-apiserver response and its metadata-only audit log.
// The log is local to this disposable fixture. Never include request bodies,
// credentials or an entire audit event in failure diagnostics.
func TestKubernetesAdmissionContext(t *testing.T) {
	dir := t.TempDir()
	policy := filepath.Join(dir, "policy.yaml")
	logPath := filepath.Join(dir, "audit.jsonl")
	checkAPI(t, os.WriteFile(policy, []byte(`apiVersion: audit.k8s.io/v1
kind: Policy
omitStages: ["RequestReceived", "ResponseStarted"]
rules:
- level: Metadata
  verbs: ["create", "patch", "delete"]
  resources:
  - group: lab.example
    resources: ["greetings", "greetings/status"]
- level: None
`), 0600))
	cfg, opts := startControlPlaneWithFlags(t, map[string]string{
		"audit-policy-file": policy, "audit-log-path": logPath, "audit-log-mode": "blocking-strict",
	})
	const webhook = "context.lab.example"
	configured := false
	for _, binary := range []string{"reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := provisionOperator(t, cfg, "audit-"+binary, rbac.PolicyRule{
				APIGroups: []string{"lab.example"}, Resources: []string{"greetings"}, Verbs: []string{"create", "delete"},
			})
			base := startWebhookWithOutput(t, binary, opts, nil, func(data []byte) { checkAdmissionLog(t, data) }, "--log-admission")
			if !configured {
				endpoint := base + "/audit-greetings"
				effect := admission.SideEffectClassNone
				timeout := int32(3)
				opts.ValidatingWebhooks = []*admission.ValidatingWebhookConfiguration{{
					ObjectMeta: metav1.ObjectMeta{Name: webhook},
					Webhooks: []admission.ValidatingWebhook{{
						Name: webhook, AdmissionReviewVersions: []string{"v1"}, SideEffects: &effect, TimeoutSeconds: &timeout,
						ClientConfig: admission.WebhookClientConfig{URL: &endpoint, CABundle: opts.LocalServingCAData},
						Rules: []admission.RuleWithOperations{{
							Operations: []admission.OperationType{admission.Create, admission.Update, admission.Delete},
							Rule:       admission.Rule{APIGroups: []string{"lab.example"}, APIVersions: []string{"v1"}, Resources: []string{"greetings", "greetings/status"}},
						}},
					}},
				}}
				checkAPI(t, opts.Install(cfg))
				configured = true
			}
			warnings := &admissionWarnings{}
			service := rest.CopyConfig(c.cfg)
			service.WarningHandlerWithContext = warnings
			dyn, err := dynamic.NewForConfig(service)
			checkAPI(t, err)
			api := dyn.Resource(schema.GroupVersionResource{Group: "lab.example", Version: "v1", Resource: "greetings"}).Namespace(c.ns)
			makeObject := func(name, message string) *unstructured.Unstructured {
				obj := upstreamGreeting()
				obj.SetNamespace(c.ns)
				obj.SetName(name)
				checkAPI(t, unstructured.SetNestedField(obj.Object, message, "spec", "message"))
				return obj
			}
			const warning = "dry-run: no changes will be persisted"
			dry := metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}}
			// Wait for the webhook configuration to propagate before
			// measuring a real create, denial, status update and deletion.
			deadline := time.Now().Add(6 * time.Second)
			for {
				_, err = api.Create(ctx, makeObject("probe", "ok"), dry)
				if err == nil && slices.Contains(warnings.take(), warning) {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("webhook not admitting dry runs with warning: %v", err)
				}
				time.Sleep(60 * time.Millisecond)
			}
			tags := func() map[string]string {
				t.Helper()
				data, err := os.ReadFile(logPath)
				checkAPI(t, err)
				lines := bytes.Split(bytes.TrimSpace(data), []byte("\n"))
				for i := len(lines) - 1; i >= 0; i-- {
					var event struct {
						Stage     string `json:"stage"`
						ObjectRef struct {
							Namespace string `json:"namespace"`
						} `json:"objectRef"`
						Annotations map[string]string `json:"annotations"`
					}
					if json.Unmarshal(lines[i], &event) != nil || event.Stage != "ResponseComplete" || event.ObjectRef.Namespace != c.ns {
						continue
					}
					out := map[string]string{}
					for key, v := range event.Annotations {
						if name, ok := strings.CutPrefix(key, webhook+"/"); ok {
							out[name] = v
						}
					}
					return out
				}
				t.Fatal("no completed audit record for this service account")
				return nil
			}
			checkTags := func(operation, subresource, old, dryrun string) {
				t.Helper()
				want := map[string]string{
					"operation": operation, "subresource": subresource, "old-object": old, "dry-run": dryrun,
					"subject": "service-account", "scope": "namespaced", "target": "named", "source": "original",
					// The apiserver writes the event ID to its own log but
					// does not forward the header on this admission request.
					"options": "present", "audit-id": "absent",
				}
				if got := tags(); !maps.Equal(got, want) {
					t.Fatalf("%s/%s audit annotations got %v, want %v", operation, subresource, got, want)
				}
			}
			_, err = api.Create(ctx, makeObject("test", "valid"), dry)
			checkAPI(t, err)
			if got := warnings.take(); !slices.Equal(got, []string{warning}) {
				t.Fatalf("unexpected dry run warnings: %v", got)
			}
			checkTags("CREATE", "root", "absent", "true")
			_, err = api.Get(ctx, "test", metav1.GetOptions{})
			if !apierrors.IsNotFound(err) {
				t.Fatalf("dry run persisted: %v", err)
			}
			_, err = api.Create(ctx, makeObject("test", "  "), metav1.CreateOptions{})
			if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), webhook) {
				t.Fatalf("expected denial from webhook: %v", err)
			}
			checkTags("CREATE", "root", "absent", "false")
			_, err = api.Create(ctx, makeObject("test", "valid"), metav1.CreateOptions{})
			checkAPI(t, err)
			checkTags("CREATE", "root", "absent", "false")
			_, err = api.Patch(ctx, "test", types.MergePatchType, []byte(`{"status":{"ready":true}}`), metav1.PatchOptions{}, "status")
			checkAPI(t, err)
			checkTags("UPDATE", "status", "present", "false")
			checkAPI(t, api.Delete(ctx, "test", metav1.DeleteOptions{}))
			checkTags("DELETE", "root", "present", "false")
			if got := warnings.take(); len(got) != 0 {
				t.Errorf("ordinary writes produced %d warnings", len(got))
			}
		})
	}
}

// The TLS health handshake and the API's audit log are independent of
// the decision hook. Only actual decisions should reach its log.
func checkAdmissionLog(t *testing.T, data []byte) {
	t.Helper()
	lines := bytes.Split(bytes.TrimSpace(data), []byte{'\n'})
	if len(lines) < 6 {
		t.Fatalf("expected a successful dry-run probe plus five decisions, got %d lines", len(lines))
	}
	uuid := regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)
	seen := map[string]bool{}
	for i, line := range lines {
		var entry map[string]any
		checkAPI(t, json.Unmarshal(line, &entry))
		uid, _ := entry["uid"].(string)
		if !uuid.MatchString(uid) || seen[uid] {
			t.Fatalf("missing or reused AdmissionReview UID in record %d", i)
		}
		seen[uid] = true
		op := "CREATE"
		switch len(lines) - i {
		case 2:
			op = "UPDATE"
		case 1:
			op = "DELETE"
		}
		expected := map[string]any{"event": "admission", "admissionID": fmt.Sprintf("a-%d", i+1), "uid": uid, "apiVersion": "lab.example/v1", "kind": "Greeting",
			"operation": op, "allowed": len(lines)-i != 4, "patched": false}
		if !maps.Equal(entry, expected) {
			t.Fatalf("missing, incorrect or unapproved admission fields at record %d", i)
		}
	}
}

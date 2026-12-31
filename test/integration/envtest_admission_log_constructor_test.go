//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	registration "k8s.io/api/admissionregistration/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
)

// Compare the decision and the constructor fields visible to the application.
// The pinned webhook receives its logger through the handler context. Process
// logs have a separate exact schema assertion in the shared CLI tests.
func TestKubernetesAdmissionLogConstructor(t *testing.T) {
	cfg, opts := startControlPlane(t)
	const identity = "constructor.lab.example"
	const private = "private-constructor-payload"
	uuid := regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)
	configured := false
	for _, binary := range []string{"upstream", "reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := provisionOperator(t, cfg, "constructor-"+binary, rbac.PolicyRule{APIGroups: []string{"lab.example"}, Resources: []string{"greetings"}, Verbs: []string{"create", "patch", "delete"}})
			check := func(data []byte) {
				t.Helper()
				for _, s := range []string{private, c.ns, c.cfg.BearerToken, "system:serviceaccount:"} {
					if s != "" && bytes.Contains(data, []byte(s)) {
						t.Fatal("sensitive admission information in decision log")
					}
				}
				lines := bytes.Split(bytes.TrimSpace(data), []byte{'\n'})
				want := []string{"CREATE", "CREATE", "UPDATE", "DELETE"}
				if len(lines) != len(want) {
					t.Fatalf("got %d decisions, want %d", len(lines), len(want))
				}
				seen := map[string]bool{}
				for i, line := range lines {
					var record struct {
						UID     string
						Allowed *bool
						Fields  map[string]string
					}
					if json.Unmarshal(line, &record) != nil || record.Allowed == nil || *record.Allowed != (i != 0) || !uuid.MatchString(record.UID) || seen[record.UID] || len(record.Fields) != 2 || record.Fields["operation"] != want[i] || record.Fields["kind"] != "Greeting" {
						t.Fatalf("unexpected decision fields, UID or outcome at record %d", i)
					}
					seen[record.UID] = true
				}
			}
			var base string
			if binary == "upstream" {
				var records bytes.Buffer
				server := webhook.NewServer(webhook.Options{Host: opts.LocalServingHost, Port: opts.LocalServingPort, CertDir: opts.LocalServingCertDir})
				server.Register("/audit-greetings", admissionConstructorFixture(t, &records, false, new(atomic.Int32)))
				run := startOperator(t, ctx, nil, server.Start)
				defer func() {
					run.stop(t)
					if !t.Failed() {
						check(records.Bytes())
					}
				}()
				awaitOperator(t, run, "upstream webhook", func() (bool, string) { return server.StartedChecker()(nil) == nil, "not yet listening" })
				base = fmt.Sprintf("https://%s:%d", opts.LocalServingHost, opts.LocalServingPort)
			} else {
				base = startWebhookWithOutput(t, binary, opts, nil, check, "--log-admission", "--admission-log-constructor=operation")
			}
			if !configured {
				endpoint := base + "/audit-greetings"
				none := registration.SideEffectClassNone
				opts.ValidatingWebhooks = []*registration.ValidatingWebhookConfiguration{{
					ObjectMeta: metav1.ObjectMeta{Name: identity},
					Webhooks: []registration.ValidatingWebhook{{
						Name: identity, AdmissionReviewVersions: []string{"v1"}, SideEffects: &none, TimeoutSeconds: new(int32(3)),
						ClientConfig: registration.WebhookClientConfig{URL: &endpoint, CABundle: opts.LocalServingCAData},
						Rules: []registration.RuleWithOperations{{
							Operations: []registration.OperationType{registration.Create, registration.Update, registration.Delete},
							Rule:       registration.Rule{APIGroups: []string{"lab.example"}, APIVersions: []string{"v1"}, Resources: []string{"greetings"}},
						}},
					}},
				}}
				checkAPI(t, opts.Install(cfg))
				configured = true
			}
			dyn, err := dynamic.NewForConfig(c.cfg)
			checkAPI(t, err)
			item := upstreamGreeting()
			item.SetNamespace(c.ns)
			item.SetName(private)
			api := dyn.Resource(item.GroupVersionKind().GroupVersion().WithResource("greetings")).Namespace(c.ns)
			item.Object["spec"] = map[string]any{"message": "  "}
			// Before webhook propagation the disposable API may accept a dry run.
			// The first denial proves readiness without additional successful reviews.
			deadline := time.Now().Add(6 * time.Second)
			for {
				_, err = api.Create(ctx, item, metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
				if apierrors.IsForbidden(err) && strings.Contains(err.Error(), identity) {
					break
				}
				if err != nil || time.Now().After(deadline) {
					t.Fatal("no admission denial from the scoped webhook")
				}
				time.Sleep(50 * time.Millisecond)
			}
			item.Object["spec"] = map[string]any{"message": private}
			_, err = api.Create(ctx, item, metav1.CreateOptions{})
			checkAPI(t, err)
			_, err = api.Patch(ctx, private, types.MergePatchType, []byte(`{"spec":{"message":"changed"}}`), metav1.PatchOptions{})
			checkAPI(t, err)
			checkAPI(t, api.Delete(ctx, private, metav1.DeleteOptions{}))
		})
	}
}

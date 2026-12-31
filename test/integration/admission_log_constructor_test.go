//go:build offline || envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/go-logr/logr"
	review "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

// StandaloneWebhook injects this base logger. Only the request-scoped
// constructor has access to the values used to populate fields. The
// handler obtains its logger exclusively from the context set by Handle.
func admissionConstructorFixture(t *testing.T, out *bytes.Buffer, disabled bool, anonymous *atomic.Int32) http.Handler {
	t.Helper()
	base := logr.FromSlogHandler(slog.NewJSONHandler(out, nil))
	hook := &admission.Webhook{
		LogConstructor: func(base logr.Logger, req *admission.Request) logr.Logger {
			if req == nil {
				anonymous.Add(1)
				return logr.Discard()
			}
			if disabled {
				return logr.Discard()
			}
			return base.WithValues("fields", map[string]string{"operation": string(req.Operation), "kind": req.Kind.Kind})
		},
		Handler: admission.HandlerFunc(func(ctx context.Context, req admission.Request) admission.Response {
			allowed := true
			if req.Operation != review.Delete {
				var item struct{ Spec struct{ Message string } }
				allowed = json.Unmarshal(req.Object.Raw, &item) == nil && strings.TrimSpace(item.Spec.Message) != ""
			}
			ctrllog.FromContext(ctx).Info("decision", "uid", string(req.UID), "allowed", allowed)
			if !allowed {
				return admission.Denied("blank message")
			}
			return admission.Allowed("")
		}),
	}
	handler, err := admission.StandaloneWebhook(hook, admission.StandaloneOptions{Logger: base})
	if err != nil {
		t.Fatal(err)
	}
	return handler
}

func TestAdmissionLogConstructorOracle(t *testing.T) {
	for _, mode := range []string{"operation", "off"} {
		t.Run(mode, func(t *testing.T) {
			var out bytes.Buffer
			var anonymous atomic.Int32
			hook := admissionConstructorFixture(t, &out, mode == "off", &anonymous)
			send := func(data []byte) *review.AdmissionResponse {
				req := httptest.NewRequest(http.MethodPost, "/audit-greetings", bytes.NewReader(data))
				req.Header.Set("Content-Type", "application/json")
				w := httptest.NewRecorder()
				hook.ServeHTTP(w, req)
				var reply review.AdmissionReview
				if json.Unmarshal(w.Body.Bytes(), &reply) != nil {
					return nil
				}
				return reply.Response
			}
			if bad := send([]byte("{")); bad == nil || bad.Allowed || bad.Result == nil || bad.Result.Code != 400 || anonymous.Load() == 0 || out.Len() != 0 {
				t.Fatal("malformed review did not use the non-request logger")
			}
			const secret = "private-constructor-fixture"
			type decision struct {
				operation, kind string
				allowed         bool
			}
			pending := map[string]decision{}
			var wg sync.WaitGroup
			for i := range 18 {
				uid := fmt.Sprintf("00000000-0000-4000-8000-%012d", i)
				op := []review.Operation{review.Create, review.Update, review.Delete}[i%3]
				kind := []string{"Greeting", "ConfigMap"}[i%2]
				allowed := op != review.Update
				pending[uid] = decision{string(op), kind, allowed}
				message := secret
				if !allowed {
					message = "  "
				}
				payload, _ := json.Marshal(map[string]any{"spec": map[string]string{"message": message}})
				info := &review.AdmissionRequest{UID: types.UID(uid), Operation: op, Kind: metav1.GroupVersionKind{Version: "v1", Kind: kind}, Name: secret, Namespace: secret, Object: runtime.RawExtension{Raw: payload}}
				info.UserInfo.Username = secret
				data, err := json.Marshal(review.AdmissionReview{TypeMeta: metav1.TypeMeta{APIVersion: "admission.k8s.io/v1", Kind: "AdmissionReview"}, Request: info})
				if err != nil {
					t.Fatal(err)
				}
				wg.Go(func() {
					r := send(data)
					if r == nil || string(r.UID) != uid || r.Allowed != allowed {
						t.Error("wrong decision or UID")
					}
				})
			}
			wg.Wait()
			if mode == "off" {
				if out.Len() != 0 {
					t.Fatal("discarded logger wrote records")
				}
				return
			}
			if bytes.Contains(out.Bytes(), []byte(secret)) {
				t.Fatal("private request information logged")
			}
			for line := range bytes.Lines(out.Bytes()) {
				var record struct {
					Msg, UID string
					Allowed  bool
					Fields   map[string]string
				}
				if json.Unmarshal(line, &record) != nil || record.Msg != "decision" {
					t.Fatal("invalid context record")
				}
				want, ok := pending[record.UID]
				if !ok || record.Allowed != want.allowed || len(record.Fields) != 2 || record.Fields["operation"] != want.operation || record.Fields["kind"] != want.kind {
					t.Fatal("request field or decision crossed contexts")
				}
				delete(pending, record.UID)
			}
			if len(pending) != 0 {
				t.Fatalf("missing %d context records", len(pending))
			}
		})
	}
}

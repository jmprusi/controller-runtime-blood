//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clientfeatures "k8s.io/client-go/features"
	clientfeaturestesting "k8s.io/client-go/features/testing"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func runRecoveringManager(ctx context.Context, cfg *rest.Config, ns string, report io.Writer) error {
	// One scoped informer owns this encoder. During initial LIST failure
	// there is no cursor yet. The failed watch has the published list RV.
	log := json.NewEncoder(report)
	observe := func(ctx context.Context, r *toolscache.Reflector, err error) {
		operation := "list"
		if r.LastSyncResourceVersion() != "" {
			operation = "watch"
		}
		var status apierrors.APIStatus
		var code int32
		if errors.As(err, &status) && ctx.Err() == nil {
			code = status.Status().Code
		}
		_ = log.Encode(map[string]any{"operation": operation, "apiVersion": "v1", "kind": "ConfigMap", "namespace": ns, "code": code})
	}
	mgr, err := manager.New(cfg, manager.Options{
		HealthProbeBindAddress: "0", Metrics: metrics.Options{BindAddress: "0"},
		Cache: cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}, DefaultWatchErrorHandler: observe},
	})
	if err != nil {
		return err
	}
	err = builder.ControllerManagedBy(mgr).Named("recovering-informer").For(&core.ConfigMap{}).
		WithOptions(controller.Options{SkipNameValidation: new(true)}).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			if req.Name != "observed" {
				return reconcile.Result{}, nil
			}
			var row core.ConfigMap
			if err := mgr.GetCache().Get(ctx, req.NamespacedName, &row); err != nil {
				return reconcile.Result{}, err
			}
			if row.Annotations["lab.example/seen"] == string(row.UID) {
				return reconcile.Result{}, nil
			}
			patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
				"resourceVersion": row.ResourceVersion, "annotations": map[string]string{"lab.example/seen": string(row.UID)},
			}})
			if err != nil {
				return reconcile.Result{}, err
			}
			return reconcile.Result{}, mgr.GetClient().Patch(ctx, &row, client.RawPatch(types.MergePatchType, patch))
		}))
	if err != nil {
		return err
	}
	return mgr.Start(ctx)
}

// The gateway briefly denies the initial LIST and rejects the first
// watch before its stream can start. Recovery has to deliver a new row
// from the second watch. No live named GET permission is available.
func TestKubernetesReflectorRecovery(t *testing.T) {
	clientfeaturestesting.SetFeatureDuringTest(t, clientfeatures.WatchListClient, false)
	cfg, _ := startControlPlane(t)
	const diagnostic = "private-reflector-message"
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 28*time.Second)
			defer cancel()
			c := createScopedOperator(t, cfg, "recovery-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"list", "watch"}},
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{"observed"}, Verbs: []string{"patch"}},
			})
			c.awaitConfigMapAccess(t, "watch", "")
			c.awaitConfigMapAccess(t, "patch", "observed")
			root := "/api/v1/namespaces/" + c.ns + "/configmaps"
			var lists, watches atomic.Int32
			trace, front := proxyKubeconfigHooks(t, c, true, func(r *http.Request, op string) bool {
				if op == "WATCH "+root && r.URL.Query().Get("sendInitialEvents") == "true" {
					t.Error("expected list-first cache")
				}
				return false
			}, func(r *http.Response) {
				if r.Request.URL.Path != root || r.StatusCode != http.StatusOK {
					return
				}
				code, reason := http.StatusForbidden, "Forbidden"
				if v := r.Request.URL.Query().Get("watch"); v == "true" || v == "1" {
					if watches.Add(1) != 1 {
						return
					}
					code, reason = http.StatusServiceUnavailable, "ServiceUnavailable"
				} else if lists.Add(1) != 1 {
					return
				}
				data, err := json.Marshal(metav1.Status{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"},
					Status: metav1.StatusFailure, Reason: metav1.StatusReason(reason), Message: diagnostic, Code: int32(code)})
				if err != nil {
					t.Error(err)
					return
				}
				_ = r.Body.Close()
				r.Status = fmt.Sprintf("%d %s", code, http.StatusText(code))
				r.StatusCode = code
				r.Body = io.NopCloser(bytes.NewReader(data))
				r.Header.Del("Content-Encoding")
				r.Header.Del("Content-Length")
				r.Header.Set("Content-Type", "application/json")
				r.ContentLength = int64(len(data))
				r.TransferEncoding = nil
			})
			var reports bytes.Buffer
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return runRecoveringManager(ctx, front, c.ns, &reports) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				cmd := c.configured(ctx, binary, "--reflector-recovery-run")
				cmd.Stdin = strings.NewReader(c.ns)
				return cmd
			}, upstream)
			defer run.stop(t)
			awaitOperator(t, run, "replacement list and watch", func() (bool, string) {
				return watches.Load() >= 2, fmt.Sprintf("lists %d, watches %d", lists.Load(), watches.Load())
			})
			maps := c.admin.CoreV1().ConfigMaps(c.ns)
			original, err := maps.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "observed", Annotations: map[string]string{"lab.example/keep": "yes"}}}, metav1.CreateOptions{})
			checkAPI(t, err)
			awaitOperator(t, run, "reconcile on the recovered watch", func() (bool, string) {
				return trace.count("ok PATCH "+root+"/observed") > 0, "waiting for first patch"
			})
			run.stop(t)
			after, err := maps.Get(ctx, "observed", metav1.GetOptions{})
			checkAPI(t, err)
			if original.UID == "" || after.Annotations["lab.example/seen"] != string(original.UID) || after.Annotations["lab.example/keep"] != "yes" {
				t.Fatal("recovered cache did not preserve the object")
			}
			for op, want := range map[string]int{"GET " + root: 3, "WATCH " + root: 2, "GET " + root + "/observed": 0, "PATCH " + root + "/observed": 1} {
				if got := trace.count(op); got != want {
					t.Errorf("%s got %d calls, want %d", op, got, want)
				}
			}
			if upstream == nil {
				reports = run.out
			}
			raw := reports.Bytes()
			if bytes.Contains(raw, []byte(diagnostic)) || bytes.Contains(raw, []byte(c.cfg.BearerToken)) {
				t.Fatal("private watch data in callback output")
			}
			var got []map[string]any
			for line := range bytes.SplitSeq(bytes.TrimSpace(raw), []byte{'\n'}) {
				var record map[string]any
				checkAPI(t, json.Unmarshal(line, &record))
				got = append(got, record)
			}
			want := []map[string]any{
				{"operation": "list", "apiVersion": "v1", "kind": "ConfigMap", "namespace": c.ns, "code": float64(403)},
				{"operation": "watch", "apiVersion": "v1", "kind": "ConfigMap", "namespace": c.ns, "code": float64(503)},
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatal("expected one initial list and one watch failure callback in order")
			}
		})
	}
}

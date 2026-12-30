//go:build envtest

package integration

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func phaseHandler() handler.EventHandler {
	type queue = workqueue.TypedRateLimitingInterface[reconcile.Request]
	emit := func(q queue, obj client.Object, field string) {
		if name := obj.GetAnnotations()[field]; name != "" {
			q.Add(reconcile.Request{NamespacedName: client.ObjectKey{Namespace: obj.GetNamespace(), Name: name}})
		}
	}
	return handler.Funcs{
		CreateFunc: func(_ context.Context, e event.CreateEvent, q queue) {
			if e.IsInInitialList {
				emit(q, e.Object, "initial")
			} else {
				emit(q, e.Object, "create")
			}
		},
		UpdateFunc: func(_ context.Context, e event.UpdateEvent, q queue) {
			emit(q, e.ObjectOld, "update-old")
			emit(q, e.ObjectNew, "update-new")
		},
		DeleteFunc: func(_ context.Context, e event.DeleteEvent, q queue) {
			if e.DeleteStateUnknown {
				emit(q, e.Object, "unknown-delete")
			} else {
				emit(q, e.Object, "delete")
			}
		},
	}
}

// Relay each Kubernetes event unchanged except the deletion of "gap".
// Replace that one event with an expired cursor and end the stream. The
// informer has to infer the missed delete from a real replacement list.
type expireOneDelete struct {
	io.Closer
	input   *bufio.Reader
	expired *atomic.Bool
	pending []byte
	end     bool
}

func (s *expireOneDelete) Read(buf []byte) (int, error) {
	if len(s.pending) == 0 {
		if s.end {
			return 0, io.EOF
		}
		line, err := s.input.ReadBytes('\n')
		if len(line) == 0 {
			return 0, err
		}
		s.pending = line
		var e struct {
			Type   string
			Object struct{ Metadata struct{ Name string } }
		}
		if json.Unmarshal(line, &e) == nil && e.Type == "DELETED" && e.Object.Metadata.Name == "gap" && s.expired.CompareAndSwap(false, true) {
			s.pending = []byte(`{"type":"ERROR","object":{"apiVersion":"v1","kind":"Status","status":"Failure","message":"fixture expired the resource version","reason":"Expired","code":410}}` + "\n")
			s.end = true
		}
	}
	n := copy(buf, s.pending)
	s.pending = s.pending[n:]
	return n, nil
}

func expiringDeleteProxy(t *testing.T, c *testCluster, secondary string, expired *atomic.Bool) (*apiTrace, *rest.Config) {
	t.Helper()
	return proxyKubeconfigHooks(t, c, true, func(r *http.Request, op string) bool {
		if op == "WATCH "+secondary {
			r.Header.Set("Accept", "application/json")
			r.Header.Set("Accept-Encoding", "identity")
		}
		return false
	}, func(r *http.Response) {
		flag := r.Request.URL.Query().Get("watch")
		if r.Request.URL.Path == secondary && (flag == "true" || flag == "1") && r.StatusCode == 200 {
			r.Body = &expireOneDelete{Closer: r.Body, input: bufio.NewReader(r.Body), expired: expired}
		}
	})
}

func requestChecks(t *testing.T, run *operatorRun, trace *apiTrace, roots string) (expect func(...string), seen func() map[string]int, want map[string]int) {
	t.Helper()
	seen = func() map[string]int {
		prefix := "GET " + roots + "/"
		got := map[string]int{}
		trace.Lock()
		defer trace.Unlock()
		for op, count := range trace.counts {
			if strings.HasPrefix(op, prefix) {
				got[strings.TrimPrefix(op, prefix)] = count
			}
		}
		return got
	}
	want = map[string]int{}
	expect = func(keys ...string) {
		t.Helper()
		for _, key := range keys {
			want[key]++
		}
		awaitOperator(t, run, strings.Join(keys, ","), func() (bool, string) {
			got := seen()
			return maps.Equal(got, want), fmt.Sprintf("requested %v, want %v", got, want)
		})
	}
	return
}

// requestChecks sees a marker as soon as the gateway accepts a request.
// Tests that assert the 404 response must also observe its completion
// before cancelling the controller. Otherwise the final GET can be cut off.
func awaitMissingMarkerReplies(t *testing.T, run *operatorRun, trace *apiTrace, roots string, want map[string]int) {
	t.Helper()
	awaitOperator(t, run, "all expected marker replies", func() (bool, string) {
		for key, n := range want {
			count := trace.count("missing GET " + roots + "/" + key)
			if count != n {
				return false, fmt.Sprintf("marker %s received %d of %d expected 404 responses", key, count, n)
			}
		}
		return true, ""
	})
}

func TestKubernetesRequestHandlers(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab, "requests"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "handlers-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list", "watch"}},
				{APIGroups: []string{""}, Resources: []string{"serviceaccounts"}, Verbs: []string{"list", "watch"}},
			})
			accounts := c.admin.CoreV1().ServiceAccounts(c.ns)
			phases := []string{"initial", "create", "update-old", "update-new", "delete", "unknown-delete"}
			fields := func(tag string) map[string]string {
				m := map[string]string{}
				for _, phase := range phases {
					m[phase] = phase + "-" + tag
				}
				return m
			}
			create := func(name string) *core.ServiceAccount {
				t.Helper()
				obj, err := accounts.Create(ctx, &core.ServiceAccount{
					ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: fields(name)},
				}, metav1.CreateOptions{})
				checkAPI(t, err)
				return obj
			}
			first := create("seed")
			base := "/api/v1/namespaces/" + c.ns + "/"
			roots, secondary := base+"configmaps", base+"serviceaccounts"
			var expired atomic.Bool
			trace, front := expiringDeleteProxy(t, c, secondary, &expired)
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return runUpstreamRequests(ctx, front, c.ns, true, phaseHandler()) }
			}
			args := []string{"kubeconfig", "v1", "ConfigMap", c.ns, "--watch", "--workers=1", "--http2", "--kubeconfig-server-options",
				"--selector=watched=yes", "--watch-filter=requests,v1,ServiceAccount,labels"}
			for _, phase := range phases {
				args = append(args, `--handle-request=v1,ServiceAccount,`+phase+`,metadata.annotations["`+phase+`"]`)
			}
			if binary != "requests" {
				args = append([]string{"requests"}, args...)
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd { return c.configured(ctx, binary, args...) }, upstream)
			defer run.stop(t)
			expect, seen, want := requestChecks(t, run, trace, roots)
			expect("initial-seed")
			first.Annotations = fields("filtered")
			first, err := accounts.Update(ctx, first, metav1.UpdateOptions{})
			checkAPI(t, err)
			create("gap")
			expect("create-gap")
			first.Labels = map[string]string{"change": "yes"}
			first.Annotations = fields("edited")
			_, err = accounts.Update(ctx, first, metav1.UpdateOptions{})
			checkAPI(t, err)
			expect("update-old-filtered", "update-new-edited")
			checkAPI(t, accounts.Delete(ctx, "seed", metav1.DeleteOptions{}))
			expect("delete-edited")
			checkAPI(t, accounts.Delete(ctx, "gap", metav1.DeleteOptions{}))
			expect("unknown-delete-gap")
			create("after")
			expect("create-after")
			awaitMissingMarkerReplies(t, run, trace, roots, want)
			run.stop(t)
			if !expired.Load() || trace.count("WATCH "+secondary) < 2 || !maps.Equal(seen(), want) {
				t.Fatalf("missed recovery or unexpected requests: %v", seen())
			}
		})
	}
}

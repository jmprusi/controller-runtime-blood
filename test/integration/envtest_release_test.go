//go:build envtest

package integration

import (
	"context"
	"fmt"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

// All participants use the same Lease. A fresh manager must be able to
// acquire it before the previous thirty-second term expires, change the
// existing child in place and leave an immediately reusable record.
func TestKubernetesLeaseRelease(t *testing.T) {
	testElectionHandoff(t, false, false)
}

// Use distinct API servers, CAs and namespace-scoped service accounts.
// The workload identity has no privileges to edit Leases. Its kubeconfig
// must never be reused for acquisition, renewal or shutdown handoff.
func TestKubernetesElectionClient(t *testing.T) {
	testElectionHandoff(t, true, false)
}

func testElectionHandoff(t *testing.T, separate, configMap bool) {
	cfg, _ := startControlPlane(t)
	const lock = "greeting-worker"
	const name = "cross-runtime"
	events := rbac.PolicyRule{APIGroups: []string{"", "events.k8s.io"}, Resources: []string{"events"}, Verbs: []string{"create", "patch", "update"}}
	election := rbac.PolicyRule{APIGroups: []string{"coordination.k8s.io"}, Resources: []string{"leases"}, Verbs: []string{"create", "get", "patch", "update"}}
	if configMap {
		election = rbac.PolicyRule{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "create", "patch"}}
	}
	var c, locks *testCluster
	if separate {
		management, _ := startControlPlane(t)
		c = provisionOperator(t, cfg, "release", events)
		locks = provisionScopedOperator(t, management, "management", []rbac.PolicyRule{
			election, events,
			{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"watch"}},
		})
	} else {
		c = provisionOperator(t, cfg, "release", election, events)
		locks = c
	}
	var leases handoffRecords = locks.admin.CoordinationV1().Leases(locks.ns)
	if configMap {
		leases = annotationLockView{locks.admin.CoreV1().ConfigMaps(locks.ns)}
	}
	configs := c.admin.CoreV1().ConfigMaps(c.ns)
	var transitions int32
	var leaseUID, childUID types.UID
	for _, binary := range []string{"upstream", controllerLab, "reference", "greeting", "upstream"} {
		ok := t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			message := fmt.Sprintf("%s-%d", binary, transitions)
			root, err := c.greetings.Get(ctx, name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) && transitions == 0 {
				root, err = c.greetings.Create(ctx, &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "lab.example/v1", "kind": "Greeting",
					"metadata": map[string]any{"name": name, "namespace": c.ns},
					"spec":     map[string]any{"message": message},
				}}, metav1.CreateOptions{})
			} else {
				checkAPI(t, err)
				checkAPI(t, unstructured.SetNestedField(root.Object, message, "spec", "message"))
				root, err = c.greetings.Update(ctx, root, metav1.UpdateOptions{})
			}
			checkAPI(t, err)
			var upstream func(context.Context) error
			if binary == "upstream" {
				term, deadline, retry := 30*time.Second, 15*time.Second, 2*time.Second
				upstream = func(ctx context.Context) error {
					opts := manager.Options{
						LeaderElection: true, LeaderElectionID: lock, LeaderElectionNamespace: locks.ns,
						LeaderElectionReleaseOnCancel: true,
						LeaseDuration:                 &term, RenewDeadline: &deadline, RetryPeriod: &retry,
					}
					if configMap {
						api, err := coreclient.NewForConfig(locks.cfg)
						if err != nil {
							return err
						}
						opts.LeaderElectionResourceLockInterface = &liveAnnotationLock{maps: api.ConfigMaps(locks.ns), namespace: locks.ns, name: lock, identity: binary}
					} else if separate {
						// The dedicated client path registers core and coordination
						// types on the supplied scheme. Keep it private while the
						// independent administrator reads from the API server.
						opts.Scheme = runtime.NewScheme()
						opts.LeaderElectionConfig = locks.cfg
						opts.LeaderElectionLabels = map[string]string{"lab.example/role": "operator", "worker": binary}
					}
					return runUpstreamGreeting(ctx, c.cfg, opts, c.ns)
				}
			}
			args := []string{"kubeconfig", c.ns, "--watch", "--conditions", "--workers=2", "--leader-elect",
				"--leader-election-id=" + lock, "--leader-election-namespace=" + locks.ns, "--leader-election-identity=" + binary,
				"--lease-duration=30", "--renew-deadline=15", "--retry-period=2", "--leader-election-release-on-cancel"}
			if separate {
				args = append(args, "--leader-election-kubeconfig="+filepath.Join(locks.dir, "operator.yaml"), "--leader-election-context=local",
					"--leader-election-label=lab.example/role=operator", "--leader-election-label=worker="+binary)
			}
			if configMap {
				args = append(args, "--leader-election-lock=configmap")
			}
			if binary != "greeting" {
				args = append([]string{"operator"}, args...)
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd { return c.configured(ctx, binary, args...) }, upstream)
			defer run.stop(t)
			var held string
			awaitOperator(t, run, "acquire and reconcile before previous term expires", func() (bool, string) {
				child, err := configs.Get(ctx, name, metav1.GetOptions{})
				if apierrors.IsNotFound(err) {
					return false, "waiting for first child"
				}
				checkAPI(t, err)
				if child.Data["message"] != message {
					return false, "waiting for child update"
				}
				live, err := c.greetings.Get(ctx, name, metav1.GetOptions{})
				checkAPI(t, err)
				gen, _, _ := unstructured.NestedInt64(live.Object, "status", "observedGeneration")
				if gen != root.GetGeneration() {
					return false, "waiting for status update"
				}
				lease, err := leases.Get(ctx, lock, metav1.GetOptions{})
				checkAPI(t, err)
				s := lease.Spec
				if s.HolderIdentity == nil || *s.HolderIdentity == "" || binary != "upstream" && *s.HolderIdentity != binary ||
					s.LeaseDurationSeconds == nil || *s.LeaseDurationSeconds != 30 || s.LeaseTransitions == nil || *s.LeaseTransitions != transitions {
					t.Fatalf("unexpected held Lease: %+v", lease)
				}
				if transitions == 0 {
					leaseUID, childUID = lease.UID, child.UID
				}
				if lease.UID != leaseUID || child.UID != childUID || !metav1.IsControlledBy(child, root) {
					t.Fatal("takeover replaced the Lease, the child or its controller")
				}
				if separate && (lease.Labels["lab.example/role"] != "operator" || lease.Labels["worker"] != binary) {
					t.Fatalf("acquired with wrong labels: %v", lease.Labels)
				}
				held = lease.ResourceVersion
				return true, ""
			})
			if separate {
				// Add an unrelated label and drift a configured one. A real
				// renewal must restore just the configured keys.
				drift := []byte(`{"metadata":{"labels":{"worker":"other","team":"infra"}}}`)
				if configMap {
					drift = []byte(`{"metadata":{"labels":{"worker":"other","team":"infra"},"annotations":{"external":"retained"}},"data":{"other":"retained"}}`)
				}
				external, err := leases.Patch(ctx, lock, types.MergePatchType, drift, metav1.PatchOptions{})
				checkAPI(t, err)
				awaitOperator(t, run, "renew the management Lease and preserve external labels", func() (bool, string) {
					now, err := leases.Get(ctx, lock, metav1.GetOptions{})
					checkAPI(t, err)
					if now.Labels["team"] != "infra" || now.UID != leaseUID {
						t.Fatalf("renewal lost the lease or external label: %+v", now)
					}
					if now.ResourceVersion == external.ResourceVersion || now.Labels["worker"] != binary {
						return false, "waiting for leadership renewal"
					}
					held = now.ResourceVersion
					return true, ""
				})
			}
			run.stop(t)
			released, err := leases.Get(ctx, lock, metav1.GetOptions{})
			checkAPI(t, err)
			s := released.Spec
			if released.ResourceVersion == held || released.UID != leaseUID || s.HolderIdentity == nil || *s.HolderIdentity != "" ||
				s.LeaseDurationSeconds == nil || *s.LeaseDurationSeconds != 1 || s.LeaseTransitions == nil || *s.LeaseTransitions != transitions ||
				s.RenewTime == nil || s.AcquireTime == nil || !s.AcquireTime.Time.Equal(s.RenewTime.Time) {
				t.Fatalf("unexpected released Lease after %s stopped: %+v", binary, released)
			}
			if separate {
				if released.Labels["team"] != "infra" || released.Labels["worker"] != binary || released.Labels["lab.example/role"] != "operator" {
					t.Fatalf("incorrect labels after release: %v", released.Labels)
				}
				if _, err := c.admin.CoordinationV1().Leases(c.ns).Get(ctx, lock, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
					t.Fatalf("unexpected workload Lease: %v", err)
				}
				if _, err := locks.admin.CoreV1().ConfigMaps(locks.ns).Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
					t.Fatalf("unexpected child on management cluster: %v", err)
				}
			}
			if configMap {
				stored, err := locks.admin.CoreV1().ConfigMaps(locks.ns).Get(ctx, lock, metav1.GetOptions{})
				checkAPI(t, err)
				if stored.Data["other"] != "retained" || stored.Annotations["external"] != "retained" {
					t.Fatal("renewal or release lost unrelated ConfigMap fields")
				}
				if _, err := locks.admin.CoordinationV1().Leases(locks.ns).Get(ctx, lock, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
					t.Fatalf("unexpected Lease alongside custom election lock: %v", err)
				}
			}
			transitions++
		})
		if !ok {
			break
		}
	}
}

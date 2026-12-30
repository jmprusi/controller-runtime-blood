//go:build envtest

package integration

import (
	"context"
	"fmt"
	"os/exec"
	"testing"
	"time"

	eventsv1 "k8s.io/api/events/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

// The sender can create and patch Events, but it has no permission to list,
// read or adopt them. All assertions use the fixture's separate admin client.
func TestKubernetesEventSeries(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"reference", controllerLab, "greeting"} {
		for _, mode := range []string{"immediate", "batch"} {
			t.Run(binary+"/"+mode, func(t *testing.T) {
				c := provisionOperator(t, cfg, "series-"+binary+"-"+mode, rbac.PolicyRule{
					APIGroups: []string{"events.k8s.io"}, Resources: []string{"events"}, Verbs: []string{"create", "patch"},
				})
				c.checkEventSeries(t, binary, mode == "batch")
			})
		}
	}
}

func (c *testCluster) checkEventSeries(t *testing.T, binary string, batch bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	worker, err := kubernetes.NewForConfig(c.cfg)
	checkAPI(t, err)
	if _, err := worker.EventsV1().Events(c.ns).List(ctx, metav1.ListOptions{}); !apierrors.IsForbidden(err) {
		t.Fatalf("unexpected Event list privileges: %v", err)
	}
	const name = "repeat"
	create := func() *unstructured.Unstructured {
		t.Helper()
		root, err := c.greetings.Create(ctx, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "lab.example/v1", "kind": "Greeting",
			"metadata": map[string]any{"name": name, "namespace": c.ns},
			"spec":     map[string]any{"message": "first"},
		}}, metav1.CreateOptions{})
		checkAPI(t, err)
		return root
	}
	first := create()
	var trace *apiTrace
	if batch {
		trace, _ = proxyKubeconfig(t, c)
	}
	run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
		args := []string{"in-cluster", c.ns, "--watch", "--workers=2", "--record-events", "--event-series-ms=30000", "--retry-base-ms=20"}
		command := c.command
		if batch {
			args[0] = "kubeconfig"
			args = append(args, "--event-batch-ms=1500", "--kubeconfig-server-options")
			command = c.configured
		}
		if binary != "greeting" {
			args = append([]string{"operator"}, args...)
		}
		return command(ctx, binary, args...)
	}, nil)
	defer run.stop(t)
	events := c.admin.EventsV1().Events(c.ns)
	check := func(root *unstructured.Unstructured, want int32) eventsv1.Event {
		t.Helper()
		var got eventsv1.Event
		awaitOperator(t, run, fmt.Sprintf("event series for %s count %d", root.GetUID(), want), func() (bool, string) {
			list, err := events.List(ctx, metav1.ListOptions{})
			checkAPI(t, err)
			n := 0
			for _, e := range list.Items {
				if e.Regarding.UID == root.GetUID() {
					n++
					got = e
				}
			}
			if n == 0 {
				return false, "no Event"
			}
			if n != 1 || got.ReportingController != "mirror.blood.dev/greetings" || got.Reason != "Reconciled" || got.Action != "Reconcile" ||
				got.Type != "Normal" || got.Note != "ConfigMap is ready" || got.Regarding.Name != name || got.Regarding.Namespace != c.ns ||
				got.Name == "" || got.UID == "" || got.ResourceVersion == "" || got.EventTime.IsZero() {
				t.Fatalf("expected one Normal Event, got %d: %+v", n, got)
			}
			if want == 1 {
				if got.Series != nil {
					t.Fatalf("first occurrence already has series %+v", got.Series)
				}
				return true, ""
			}
			if got.Series == nil || got.Series.Count < want {
				return false, fmt.Sprintf("waiting for update: %+v", got.Series)
			}
			if got.Series.Count != want || !got.Series.LastObservedTime.Time.After(got.EventTime.Time) {
				t.Fatalf("unexpected series %+v", got.Series)
			}
			return true, ""
		})
		return got
	}
	initial := check(first, 1)
	last := initial
	end := int32(3)
	if batch {
		end = 6
	}
	for i := int32(2); i <= end; i++ {
		data := []byte(fmt.Sprintf(`{"spec":{"message":"generation-%d"}}`, i))
		nextRoot, err := c.greetings.Patch(ctx, name, types.MergePatchType, data, metav1.PatchOptions{})
		checkAPI(t, err)
		if batch && i > 2 && i < end {
			// Give each generation a completed reconciliation without
			// requiring an Event write for each occurrence.
			awaitOperator(t, run, "observed generation before next edit", func() (bool, string) {
				root, err := c.greetings.Get(ctx, name, metav1.GetOptions{})
				checkAPI(t, err)
				generation, _, _ := unstructured.NestedInt64(root.Object, "status", "observedGeneration")
				return generation == nextRoot.GetGeneration(), fmt.Sprint(root.Object["status"])
			})
			continue
		}
		next := check(first, i)
		if next.UID != initial.UID || next.ResourceVersion == last.ResourceVersion || !next.EventTime.Time.Equal(initial.EventTime.Time) ||
			last.Series != nil && !next.Series.LastObservedTime.Time.After(last.Series.LastObservedTime.Time) {
			t.Fatalf("lost Event identity or timestamp on update: %+v", next)
		}
		last = next
	}
	if batch {
		path := "/apis/events.k8s.io/v1/namespaces/" + c.ns + "/events"
		posts, patches := trace.count("POST "+path), trace.count("PATCH "+path+"/"+initial.Name)
		if posts != 1 || patches != 2 {
			t.Fatalf("six occurrences should need one create and two patches, got %d and %d", posts, patches)
		}
	}
	uid := first.GetUID()
	checkAPI(t, c.greetings.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}))
	awaitOperator(t, run, "deletion before name reuse", func() (bool, string) {
		_, err := c.greetings.Get(ctx, name, metav1.GetOptions{})
		_, childErr := c.admin.CoreV1().ConfigMaps(c.ns).Get(ctx, name, metav1.GetOptions{})
		return apierrors.IsNotFound(err) && apierrors.IsNotFound(childErr), fmt.Sprintf("%v / %v", err, childErr)
	})
	replacement := create()
	fresh := check(replacement, 1)
	if fresh.UID == initial.UID || fresh.Regarding.UID == uid {
		t.Fatal("new owner reused a deleted owner's series")
	}
	original, err := events.Get(ctx, initial.Name, metav1.GetOptions{})
	checkAPI(t, err)
	if original.ResourceVersion != last.ResourceVersion {
		t.Fatal("previous owner's Event was modified")
	}
}

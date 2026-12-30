//go:build envtest && resources && (darwin || linux)

package integration

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
)

// Each trial uses a new namespace, service account, process and set of
// roots. The loopback control plane is provisioned before the first warmup.
type liveRoot struct {
	name       string
	uid        types.UID
	child      types.UID
	transition string
}

func (c *testCluster) seedLiveRoots(t *testing.T, ctx context.Context, count int) []liveRoot {
	t.Helper()
	roots := make([]liveRoot, count)
	for i := range roots {
		name := fmt.Sprintf("hello-%03d", i)
		root := upstreamGreeting()
		root.SetNamespace(c.ns)
		root.SetName(name)
		root.Object["spec"] = map[string]any{"message": "first-" + name}
		current, err := c.greetings.Create(ctx, root, metav1.CreateOptions{})
		checkAPI(t, err)
		roots[i] = liveRoot{name: name, uid: current.GetUID()}
	}
	return roots
}

// Four senders introduce a second batch of real spec changes. This
// controlled write load is included in the elapsed update measurement.
func (c *testCluster) updateLiveRoots(ctx context.Context, roots []liveRoot) error {
	var group sync.WaitGroup
	const writers = 4
	errs := make(chan error, writers)
	for i := range writers {
		group.Go(func() {
			for j := i; j < len(roots); j += writers {
				r := roots[j]
				body := fmt.Appendf(nil, `{"spec":{"message":"second-%s"}}`, r.name)
				next, err := c.greetings.Patch(ctx, r.name, types.MergePatchType, body, metav1.PatchOptions{})
				if err != nil {
					errs <- err
					return
				}
				if next.GetUID() != r.uid || next.GetGeneration() != 2 {
					errs <- fmt.Errorf("unexpected update revision for %s", r.name)
					return
				}
			}
		})
	}
	group.Wait()
	close(errs)
	return <-errs
}

// The observer is already watching at the time the clock starts. End the
// phase at the last distinct Ready revision. Verify persisted state below.
func awaitLiveRoots(t *testing.T, ctx context.Context, p *operatorRun, events watch.Interface, roots []liveRoot, generation int64, updates <-chan error) {
	t.Helper()
	pending := make(map[types.UID]string, len(roots))
	for _, r := range roots {
		pending[r.uid] = r.name
	}
	for len(pending) > 0 || updates != nil {
		select {
		case err := <-updates:
			checkAPI(t, err)
			updates = nil
		case <-ctx.Done():
			t.Fatalf("waiting for %d readiness updates for generation %d: %v", len(pending), generation, ctx.Err())
		case <-p.done:
			t.Fatalf("operator exited before convergence: %v %s", p.err, p.out.String())
		case event, ok := <-events.ResultChan():
			if !ok || event.Type == watch.Error {
				t.Fatalf("readiness watch failed: %v", event)
			}
			if event.Type == watch.Bookmark {
				continue
			}
			obj, ok := event.Object.(*unstructured.Unstructured)
			if !ok || event.Type != watch.Modified {
				t.Fatalf("unexpected root notification %v", event)
			}
			if name, waiting := pending[obj.GetUID()]; !waiting || name != obj.GetName() {
				continue
			}
			observed, _, _ := unstructured.NestedInt64(obj.Object, "status", "observedGeneration")
			ready, _, _ := unstructured.NestedBool(obj.Object, "status", "ready")
			if ready && observed == generation && obj.GetGeneration() == generation {
				delete(pending, obj.GetUID())
			}
		}
	}
}

// A correct status alone is insufficient. Verify finalizer, condition,
// controller UID, child identity and data for every object in both phases.
func (c *testCluster) verifyLiveRoots(t *testing.T, ctx context.Context, roots []liveRoot, generation int64, prefix string) {
	t.Helper()
	list, err := c.greetings.List(ctx, metav1.ListOptions{})
	checkAPI(t, err)
	cms, err := c.admin.CoreV1().ConfigMaps(c.ns).List(ctx, metav1.ListOptions{})
	checkAPI(t, err)
	if len(list.Items) != len(roots) || len(cms.Items) != len(roots) {
		t.Fatalf("unexpected totals: %d greetings %d ConfigMaps, want %d each", len(list.Items), len(cms.Items), len(roots))
	}
	byName := map[string]*liveRoot{}
	for i := range roots {
		byName[roots[i].name] = &roots[i]
	}
	for _, item := range list.Items {
		r := byName[item.GetName()]
		ready, _, _ := unstructured.NestedBool(item.Object, "status", "ready")
		observed, _, _ := unstructured.NestedInt64(item.Object, "status", "observedGeneration")
		reason, _, _ := unstructured.NestedString(item.Object, "status", "reason")
		conditions, _, _ := unstructured.NestedSlice(item.Object, "status", "conditions")
		if r == nil || item.GetUID() != r.uid || !slices.Contains(item.GetFinalizers(), upstreamFinalizer) || !ready ||
			observed != generation || item.GetGeneration() != generation || reason != "Reconciled" || len(conditions) != 1 {
			t.Fatalf("unexpected root state: %v", item.Object)
		}
		condition, ok := conditions[0].(map[string]any)
		stamp, _ := condition["lastTransitionTime"].(string)
		if !ok || condition["type"] != "Ready" || condition["status"] != "True" || condition["observedGeneration"] != generation ||
			condition["reason"] != "Reconciled" || stamp == "" || (r.transition != "" && stamp != r.transition) {
			t.Fatalf("invalid condition for %s: %v", r.name, conditions)
		}
		r.transition = stamp
	}
	for i := range cms.Items {
		cm := &cms.Items[i]
		r := byName[cm.Name]
		ref := metav1.GetControllerOf(cm)
		if r == nil || ref == nil || ref.UID != r.uid || ref.Kind != "Greeting" || ref.APIVersion != "lab.example/v1" ||
			ref.Name != r.name || cm.Data["message"] != prefix+r.name || cm.UID == "" || (r.child != "" && cm.UID != r.child) {
			t.Fatalf("unexpected dependent: %v", cm)
		}
		r.child = cm.UID
	}
}

func (c *testCluster) liveTrial(t *testing.T, binary string, n int) measurement {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	roots := c.seedLiveRoots(t, ctx, n)
	known, err := c.greetings.List(ctx, metav1.ListOptions{})
	checkAPI(t, err)
	events, err := c.greetings.Watch(ctx, metav1.ListOptions{ResourceVersion: known.GetResourceVersion()})
	checkAPI(t, err)
	defer events.Stop()
	var cmd *exec.Cmd
	start := time.Now()
	run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
		if binary == "upstream-greeting" {
			cmd = exec.CommandContext(ctx, "../../.build/"+binary, c.cfg.Host, c.ns, c.dir)
			cmd.Env = c.env
		} else {
			cmd = c.command(ctx, binary, "in-cluster", c.ns, "--watch", "--conditions", "--workers=4", "--http2")
		}
		return cmd
	}, nil)
	defer run.stop(t)
	awaitLiveRoots(t, ctx, run, events, roots, 1, nil)
	cold := time.Since(start)
	c.verifyLiveRoots(t, ctx, roots, 1, "first-")
	// Consume the status watch while changes are in flight. Otherwise a
	// blocked observer could make its own backlog part of the update time.
	updated := make(chan error, 1)
	beginUpdates := time.Now()
	go func() { updated <- c.updateLiveRoots(ctx, roots) }()
	awaitLiveRoots(t, ctx, run, events, roots, 2, updated)
	warm := time.Since(beginUpdates)
	run.stop(t)
	if t.Failed() || cmd.ProcessState == nil || !cmd.ProcessState.Success() {
		t.Fatalf("bad exit from %s", binary)
	}
	c.verifyLiveRoots(t, ctx, roots, 2, "second-")
	m := processMeasurement(cmd.ProcessState, cold)
	m.stream = float64(warm) / 1e6
	return m
}

func TestLiveOperatorResources(t *testing.T) {
	cfg, _ := startControlPlane(t)
	cfg.QPS = -1
	const roots, trials = 100, 11
	binaries := []string{"upstream-greeting", "greeting"}
	for _, name := range binaries {
		stat, err := os.Stat("../../.build/" + name)
		checkAPI(t, err)
		t.Logf("live binary=%s protocol=h2 bytes=%d", name, stat.Size())
	}
	for i := -1; i < trials; i++ {
		for j := range binaries {
			k := (i + 1 + j) % 2
			namespace := fmt.Sprintf("measure-%02d-%d", i+1, k)
			c := provisionOperator(t, cfg, namespace)
			m := c.liveTrial(t, binaries[k], roots)
			t.Logf("live binary=%s roots=%d run=%d cold_ms=%.3f update_ms=%.3f cpu_ms=%.3f peak_MiB=%.3f",
				binaries[k], roots, i, m.wall, m.stream, m.cpu, m.rss)
		}
	}
}

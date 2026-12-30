//go:build envtest

package integration

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

// Read through the server's real initial events and BOOKMARK, then hold
// subsequent bytes behind a gate. The mutation response uses a different
// stream and is delivered immediately, with its real resourceVersion.
type delayedWatch struct {
	io.ReadCloser
	ctx     context.Context
	hold    *atomic.Bool
	release <-chan struct{}
	blocked func()
}

func (w *delayedWatch) Read(buf []byte) (int, error) {
	n, err := w.ReadCloser.Read(buf)
	if n > 0 && w.hold.Load() {
		w.blocked()
		select {
		case <-w.release:
		case <-w.ctx.Done():
			return 0, w.ctx.Err()
		}
	}
	return n, err
}

func TestKubernetesReadYourWrites(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab, "greeting"} {
		for _, mode := range []string{"get", "list", "disabled", "metadata-get", "metadata-list", "transform-get", "transform-list", "dynamic-get", "dynamic-list"} {
			t.Run(binary+"/"+mode, func(t *testing.T) {
				c := provisionOperator(t, cfg, "rv-"+binary+"-"+mode)
				c.exerciseReadYourWrites(t, binary, mode)
			})
		}
	}
}

func (c *testCluster) exerciseReadYourWrites(t *testing.T, binary, mode string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	const name, message = "hello", "steady"
	enabled := mode != "disabled"
	metadata := strings.HasPrefix(mode, "metadata-")
	separate := binary == "upstream" && metadata
	if !enabled {
		mode = "get"
	}
	root := upstreamGreeting()
	root.SetName(name)
	root.SetNamespace(c.ns)
	root.SetFinalizers([]string{upstreamFinalizer})
	root.Object["spec"] = map[string]any{"message": message}
	root, err := c.greetings.Create(ctx, root, metav1.CreateOptions{})
	checkAPI(t, err)
	maps := c.admin.CoreV1().ConfigMaps(c.ns)
	owner := metav1.NewControllerRef(root, root.GroupVersionKind())
	owner.BlockOwnerDeletion = new(false)
	original, err := maps.Create(ctx, &core.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: name, OwnerReferences: []metav1.OwnerReference{*owner}},
		Data:       map[string]string{"message": message},
	}, metav1.CreateOptions{})
	checkAPI(t, err)

	// The first live read happens after cache sync. At this point the cache
	// already contains the desired data and the correct owner. Drift the live
	// object, then allow its repair, hiding both events from the cache.
	children := "/api/v1/namespaces/" + c.ns + "/configmaps"
	child := children + "/" + name
	status := "PATCH /apis/lab.example/v1/namespaces/" + c.ns + "/greetings/" + name + "/status"
	first := make(chan struct{})
	forward := make(chan struct{})
	unblockRequest := sync.OnceFunc(func() { close(forward) })
	paused := make(chan struct{})
	markPaused := sync.OnceFunc(func() { close(paused) })
	release := make(chan struct{})
	unblockWatch := sync.OnceFunc(func() { close(release) })
	var hold, partialWatch, fullWatch atomic.Bool
	trace, front := proxyKubeconfigHooks(t, c, true, func(r *http.Request, op string) bool {
		if op == "GET "+child && hold.CompareAndSwap(false, true) {
			close(first)
			select {
			case <-forward:
			case <-r.Context().Done():
				return true
			}
		}
		return false
	}, func(r *http.Response) {
		q := r.Request.URL.Query()
		if r.Request.URL.Path == children && (q.Get("watch") == "true" || q.Get("watch") == "1") && r.StatusCode == http.StatusOK {
			if strings.Contains(r.Request.Header.Get("Accept"), "as=PartialObjectMetadata") {
				partialWatch.Store(true)
			} else {
				fullWatch.Store(true)
				// For typed writes upstream registers a second informer before
				// submitting the PATCH. Gate only the one used for confirmation.
				if separate {
					return
				}
			}
			r.Body = &delayedWatch{ReadCloser: r.Body, ctx: r.Request.Context(), hold: &hold, release: release, blocked: markPaused}
		}
	})
	args := []string{"kubeconfig", c.ns, "--kubeconfig-server-options", "--http2", "--watch", "--conditions", "--confirm-child=" + mode}
	if enabled {
		args = append(args, "--read-your-writes")
	}
	if binary != "greeting" {
		args = append([]string{"operator"}, args...)
	}
	var upstream func(context.Context) error
	if binary == "upstream" {
		upstream = func(ctx context.Context) error {
			opts := manager.Options{Client: client.Options{Cache: &client.CacheOptions{EnableReadYourWritesConsistency: &enabled}}}
			return runUpstreamGreetingWithConfirmation(ctx, front, opts, mode, c.ns)
		}
	}
	run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd { return c.configured(ctx, binary, args...) }, upstream)
	defer run.stop(t)
	defer unblockRequest()
	defer unblockWatch()
	await := func(step string, event <-chan struct{}) {
		t.Helper()
		select {
		case <-event:
		case <-run.done:
			t.Fatalf("%s: stopped early: %v %s", step, run.err, run.out.String())
		case <-time.After(10 * time.Second):
			t.Fatalf("%s: timed out", step)
		}
	}
	await("synced initial cache", first)
	drift, err := maps.Patch(ctx, name, types.MergePatchType, []byte(`{"data":{"message":"drift"}}`), metav1.PatchOptions{})
	checkAPI(t, err)
	unblockRequest()
	await("blocked watch event", paused)
	awaitOperator(t, run, "committed repair", func() (bool, string) {
		return trace.count("ok PATCH "+child) == 1, fmt.Sprintf("repair requests %d", trace.count("PATCH "+child))
	})
	repaired, err := maps.Get(ctx, name, metav1.GetOptions{})
	checkAPI(t, err)
	if repaired.UID != original.UID || repaired.ResourceVersion == original.ResourceVersion || repaired.ResourceVersion == drift.ResourceVersion || repaired.Data["message"] != message {
		t.Fatalf("failed to restore the ConfigMap in place: %v", repaired)
	}
	awaitReady := func() {
		t.Helper()
		awaitOperator(t, run, "confirmed child", func() (bool, string) {
			got, err := c.greetings.Get(ctx, name, metav1.GetOptions{})
			checkAPI(t, err)
			ready, _, _ := unstructured.NestedBool(got.Object, "status", "ready")
			gen, _, _ := unstructured.NestedInt64(got.Object, "status", "observedGeneration")
			return ready && gen == root.GetGeneration(), fmt.Sprintf("status=%v", got.Object["status"])
		})
	}
	if enabled {
		select {
		case <-run.done:
			t.Fatalf("exited while waiting: %v %s", run.err, run.out.String())
		case <-time.After(300 * time.Millisecond):
		}
		if n := trace.count(status); n != 0 {
			t.Fatalf("%d premature status writes while the watch was behind", n)
		}
		// Upstream scopes consistency to each representation. A typed
		// write cannot block a PartialObjectMetadata read, so this path
		// depends on the exact UID and revision check and timed requeue.
		// The native hosts have one representation per physical feed.
		if separate {
			awaitOperator(t, run, "metadata recheck", func() (bool, string) {
				return trace.count("GET "+child) >= 2, "expected requeue for stale metadata"
			})
			if n := trace.count(status); n != 0 {
				t.Fatalf("stale metadata led to %d premature status writes", n)
			}
		} else if n := trace.count("GET " + child); n != 1 {
			t.Fatalf("expected a single live read, got %d while the watch was behind", n)
		}
		unblockWatch()
		awaitReady()
	} else {
		// With the upstream default the already-matching old cache entry
		// suffices. This positive control proves that the gate is selective.
		awaitReady()
		unblockWatch()
	}
	if partialWatch.Load() != metadata || fullWatch.Load() != (!metadata || separate) {
		t.Fatalf("unexpected watches: metadata=%t, full=%t", partialWatch.Load(), fullWatch.Load())
	}
	trace.require(t, "WATCH "+children, "ok PATCH "+child, "ok "+status)
	if strings.HasPrefix(mode, "dynamic-") && trace.count("WATCH "+children) != 1 {
		t.Fatalf("expected one lazy watch, got %d", trace.count("WATCH "+children))
	}
	if n := trace.count("PATCH " + child); n != 1 {
		t.Fatalf("expected a single child repair, got %d", n)
	}
}

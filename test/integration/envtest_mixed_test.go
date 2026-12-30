//go:build envtest

package integration

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os/exec"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

// The Greeting writer's child mapping and the key reader share a filtered
// partial-metadata feed. The annotation policy needs its own full-object
// ConfigMap feed. All three must become ready and keep working on drift.
func (c *testCluster) testMixed(t *testing.T, binary string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	configs := c.admin.CoreV1().ConfigMaps(c.ns)
	create, get := metav1.CreateOptions{}, metav1.GetOptions{}
	const name = "shared"
	const annotation = "mirror.blood.dev/message"
	root, err := c.greetings.Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "lab.example/v1", "kind": "Greeting",
		"metadata": map[string]any{"name": name, "namespace": c.ns},
		"spec":     map[string]any{"message": "from the operator"},
	}}, create)
	checkAPI(t, err)
	_, err = configs.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "other", Labels: map[string]string{"mirror.blood.dev/enabled": "true"}}, Data: map[string]string{"message": "from the policy"}}, create)
	checkAPI(t, err)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	checkAPI(t, err)
	addr := listener.Addr().String()
	checkAPI(t, listener.Close())
	args := []string{"manager", "kubeconfig", "--watch", "--cache", "--share-informers", "--workers=2", "--list-page-size=1", "--health-probe-bind-address=" + addr,
		"--controller=writer,lab.example/v1,Greeting," + c.ns + ",greeting",
		"--controller=reader,v1,ConfigMap," + c.ns + ",requests",
		"--controller=annotator,v1,ConfigMap," + c.ns + ",message",
		"--map=writer,v1,ConfigMap,metadata.name,metadata.name",
		"--strip-managed-fields=writer,lab.example/v1,Greeting",
	}
	for _, controller := range []string{"writer", "reader"} {
		args = append(args, "--metadata-only="+controller+",v1,ConfigMap",
			"--strip-managed-fields="+controller+",v1,ConfigMap",
			"--watch-field-selector="+controller+",v1,ConfigMap,metadata.name="+name)
	}
	for _, controller := range []string{"writer", "reader", "annotator"} {
		args = append(args, "--ready-check="+controller+",reconciled,"+controller)
	}
	run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd { return c.configured(ctx, binary, args...) }, nil)
	defer run.stop(t)
	h := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 800 * time.Millisecond}
	defer h.CloseIdleConnections()
	var child *core.ConfigMap
	awaitOperator(t, run, "coordinated startup and first callbacks", func() (bool, string) {
		res, err := h.Get("http://" + addr + "/readyz")
		if err != nil {
			return false, err.Error()
		}
		defer res.Body.Close()
		if res.StatusCode != 200 {
			return false, res.Status
		}
		other, err := configs.Get(ctx, "other", get)
		checkAPI(t, err)
		child, err = configs.Get(ctx, name, get)
		checkAPI(t, err)
		if other.Annotations[annotation] != "from the policy" || child.Data["message"] != "from the operator" ||
			!metav1.IsControlledBy(child, root) || child.Annotations[annotation] != "" {
			t.Fatalf("unexpected writes: child=%v annotations=%v other=%v", child.Data, child.Annotations, other.Annotations)
		}
		active, err := c.greetings.Get(ctx, name, get)
		checkAPI(t, err)
		ready, _, err := unstructured.NestedBool(active.Object, "status", "ready")
		checkAPI(t, err)
		return ready, "waiting for status"
	})
	// An external writer changes a data field which isn't in the watch
	// payload. Its new revision alone must wake the Greeting reconciler.
	_, err = configs.Patch(ctx, name, types.MergePatchType, []byte(`{"data":{"message":"drift","keep":"preserved"}}`), metav1.PatchOptions{})
	checkAPI(t, err)
	awaitOperator(t, run, "recovery through a projected secondary", func() (bool, string) {
		got, err := configs.Get(ctx, name, get)
		checkAPI(t, err)
		return got.UID == child.UID && got.Data["message"] == "from the operator" && got.Data["keep"] == "preserved", fmt.Sprint(got.Data)
	})
	uid := root.GetUID()
	checkAPI(t, c.greetings.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}))
	awaitOperator(t, run, "finalized removal", func() (bool, string) {
		_, rootErr := c.greetings.Get(ctx, name, get)
		_, childErr := configs.Get(ctx, name, get)
		return apierrors.IsNotFound(rootErr) && apierrors.IsNotFound(childErr), fmt.Sprintf("root %v, child %v", rootErr, childErr)
	})
}

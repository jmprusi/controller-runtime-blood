//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

// Verify the API server's actual revision semantics, including the handoff
// from synthetic initial events to live events on the same response.
func TestKubernetesClientStreaming(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			c := provisionOperator(t, cfg, "stream-client-"+binary)
			c.testStreamingClient(t, binary)
		})
	}
}

func (c *testCluster) testStreamingClient(t *testing.T, binary string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	configs := c.admin.CoreV1().ConfigMaps(c.ns)
	selected := map[string]string{"stream": "yes"}
	create := func(name string, labels map[string]string) *core.ConfigMap {
		t.Helper()
		cm, err := configs.Create(ctx, &core.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
			Data:       map[string]string{"marker": "original"},
		}, metav1.CreateOptions{})
		checkAPI(t, err)
		return cm
	}
	a := create("a", selected)
	create("excluded", nil)
	z := create("z", selected)
	snapshot := z.ResourceVersion
	a.Data["marker"] = "changed"
	a, err := configs.Update(ctx, a, metav1.UpdateOptions{})
	checkAPI(t, err)
	command := func(verb string, extra ...string) []string {
		return append([]string{"client", "in-cluster", verb, "v1", "ConfigMap",
			"--namespace=" + c.ns, "--label-selector=stream=yes", "--timeout-seconds=3"}, extra...)
	}
	cases := []struct{ match, rv, marker string }{
		{"Exact", snapshot, "original"},
		{"NotOlderThan", a.ResourceVersion, "changed"},
	}
	for _, tc := range cases {
		args := command("list", "--resource-version-match="+tc.match, "--resource-version="+tc.rv, "--all-pages", "--limit=1")
		data, err := c.command(ctx, binary, args...).CombinedOutput()
		var list core.ConfigMapList
		if err != nil || json.Unmarshal(data, &list) != nil || len(list.Items) != 2 || list.Continue != "" ||
			list.Items[0].UID != a.UID || list.Items[1].UID != z.UID || list.Items[0].Data["marker"] != tc.marker ||
			list.ResourceVersion == "" || tc.match == "Exact" && list.ResourceVersion != snapshot {
			t.Fatalf("%s list at %q: %v %s", tc.match, tc.rv, err, data)
		}
	}
	cmd := c.command(ctx, binary, command("watch", "--send-initial-events", "--metadata-only", "--resource-version="+a.ResourceVersion)...)
	var diagnostic bytes.Buffer
	cmd.Stderr = &diagnostic
	output, err := cmd.StdoutPipe()
	checkAPI(t, err)
	checkAPI(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			cancel()
			_ = cmd.Wait()
		}
		if t.Failed() {
			t.Logf("watch stderr: %s", diagnostic.String())
		}
	}()
	dec := json.NewDecoder(output)
	want := map[types.UID]string{a.UID: a.ResourceVersion, z.UID: z.ResourceVersion}
	var bookmark, modified string
	for {
		var event struct {
			Type   string                    `json:"type"`
			Object unstructured.Unstructured `json:"object"`
		}
		if err := dec.Decode(&event); err == io.EOF {
			break
		} else {
			checkAPI(t, err)
		}
		obj := &event.Object
		if obj.GetKind() != "PartialObjectMetadata" || obj.GetAPIVersion() != "meta.k8s.io/v1" ||
			obj.GetResourceVersion() == "" || obj.Object["data"] != nil {
			t.Fatalf("unexpected metadata event: %v", event)
		}
		switch event.Type {
		case "ADDED":
			if bookmark != "" || want[obj.GetUID()] != obj.GetResourceVersion() || obj.GetNamespace() != c.ns || obj.GetLabels()["stream"] != "yes" {
				t.Fatalf("unexpected initial event: %v", event)
			}
			delete(want, obj.GetUID())
		case "BOOKMARK":
			if obj.GetAnnotations()[metav1.InitialEventsAnnotationKey] != "true" {
				continue
			}
			if bookmark != "" || len(want) != 0 {
				t.Fatalf("premature or duplicate initial bookmark: %v", event)
			}
			bookmark = obj.GetResourceVersion()
			a.Data["marker"] = "live"
			a, err = configs.Update(ctx, a, metav1.UpdateOptions{})
			checkAPI(t, err)
		case "MODIFIED":
			if bookmark == "" || modified != "" || obj.GetUID() != a.UID || obj.GetResourceVersion() != a.ResourceVersion {
				t.Fatalf("unexpected live event: %v", event)
			}
			modified = obj.GetResourceVersion()
		default:
			t.Fatalf("unexpected event: %v", event)
		}
	}
	checkAPI(t, cmd.Wait())
	if bookmark == "" || modified == "" || bookmark == modified {
		t.Fatalf("missing transition to live watch: initial=%s modified=%s", bookmark, modified)
	}
}

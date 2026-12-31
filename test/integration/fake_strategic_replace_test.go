//go:build offline

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os/exec"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type strategicReplaceCase struct {
	name, patch, outcome string
	absent, dryRun       bool
}

type strategicReplaceTrace struct {
	Before  core.Pod        `json:"before"`
	After   core.Pod        `json:"after"`
	Event   *core.Pod       `json:"event"`
	Type    watch.EventType `json:"type"`
	Outcome string          `json:"outcome"`
}

func (tc strategicReplaceCase) seed() *core.Pod {
	pod := strategicPod()
	// Unlike an API server, the pinned fake retains supplied generations
	// even when a patch changes the spec. Verify that contract explicitly.
	pod.Generation = 7
	pod.Annotations = map[string]string{"keep": "safe"}
	if tc.absent {
		pod.Labels = nil
	}
	return pod
}

func (tc strategicReplaceCase) upstream(t *testing.T) strategicReplaceTrace {
	t.Helper()
	ctx := t.Context()
	pod := tc.seed()
	c := fake.NewClientBuilder().WithObjects(pod.DeepCopy()).Build()
	sub := watchPod(t, c, client.InNamespace(pod.Namespace))
	trace := strategicReplaceTrace{Outcome: "ok"}
	key := client.ObjectKeyFromObject(pod)
	if err := c.Get(ctx, key, &trace.Before); err != nil {
		t.Fatal(err)
	}
	var opts []client.PatchOption
	if tc.dryRun {
		opts = append(opts, client.DryRunAll)
	}
	err := c.Patch(ctx, pod, client.RawPatch(types.StrategicMergePatchType, []byte(tc.patch)), opts...)
	switch {
	case apierrors.IsConflict(err):
		trace.Outcome = "conflict"
	case err != nil:
		trace.Outcome = "invalid"
	}
	if err := c.Get(ctx, key, &trace.After); err != nil {
		t.Fatal(err)
	}
	// The tracker publishes synchronously. Capture a single event and fail
	// immediately if the write produced an extra notification.
	select {
	case event, open := <-sub.ResultChan():
		obj, ok := event.Object.(*core.Pod)
		if !open || !ok {
			t.Fatalf("%s: expected a Pod event, got %T", tc.name, event.Object)
		}
		trace.Event, trace.Type = obj, event.Type
	default:
	}
	quietWatch(t, sub)
	return trace
}

func (tc strategicReplaceCase) check(t *testing.T, got strategicReplaceTrace) {
	t.Helper()
	seed := tc.seed()
	before := &got.Before
	if before.Name != seed.Name || before.Namespace != seed.Namespace || before.Generation != seed.Generation || before.UID == "" || before.ResourceVersion == "" ||
		!equality.Semantic.DeepEqual(before.Spec, seed.Spec) || !equality.Semantic.DeepEqual(before.Labels, seed.Labels) || !equality.Semantic.DeepEqual(before.Annotations, seed.Annotations) {
		t.Fatal("wrong initial Pod contents or identity")
	}
	if got.Outcome != tc.outcome {
		t.Fatalf("got %q, want %q", got.Outcome, tc.outcome)
	}
	if tc.dryRun || tc.outcome != "ok" {
		if got.Type != "" || got.Event != nil || !equality.Semantic.DeepEqual(before, &got.After) {
			t.Fatal("dry-run or rejected patch changed storage or emitted a watch event")
		}
		return
	}
	if got.After.ResourceVersion == "" || got.After.ResourceVersion == before.ResourceVersion || got.Type != watch.Modified || got.Event == nil {
		t.Fatal("successful strategic replace must advance the revision and emit one MODIFIED event")
	}
	want := before.DeepCopy()
	want.ResourceVersion = got.After.ResourceVersion
	switch tc.name {
	case "replace-env":
		want.Spec.Containers[0].Env = []core.EnvVar{{Name: "NEW", Value: "one"}}
	case "clear-env":
		want.Spec.Containers[0].Env = nil
	case "replace-labels":
		want.Labels = map[string]string{"team": "blue"}
	case "absent-labels":
		// In the pinned strategicpatch implementation removeDirectives
		// drops the entire directive-bearing map when the key was absent.
		want.Labels = nil
	default:
		t.Fatal("missing replacement expectation")
	}
	// A typed Pod can omit an empty env slice. Compare its Kubernetes
	// value, including all untouched sibling fields and the observed UID.
	for label, obj := range map[string]*core.Pod{"stored": &got.After, "event": got.Event} {
		if !equality.Semantic.DeepEqual(obj.ObjectMeta, want.ObjectMeta) || !equality.Semantic.DeepEqual(obj.Spec, want.Spec) || !equality.Semantic.DeepEqual(obj.Status, want.Status) {
			t.Fatalf("unexpected %s Pod metadata, spec or status: got %+v, want %+v", label, obj, want)
		}
	}
}

func TestFakeStrategicReplace(t *testing.T) {
	const list = `{"spec":{"containers":[{"name":"app","env":[{"$patch":"replace"},{"name":"NEW","value":"one"}]}]}}`
	const labels = `{"metadata":{"labels":{"$patch":"replace","team":"blue"}}}`
	cases := []strategicReplaceCase{
		{name: "replace-env", patch: list, outcome: "ok"},
		{name: "clear-env", patch: `{"spec":{"containers":[{"name":"app","env":[{"$patch":"replace"}]}]}}`, outcome: "ok"},
		{name: "replace-labels", patch: labels, outcome: "ok"},
		{name: "absent-labels", patch: labels, outcome: "ok", absent: true},
		{name: "dry-run", patch: list, outcome: "ok", dryRun: true},
		{name: "stale", patch: `{"metadata":{"resourceVersion":"0","labels":{"$patch":"replace","team":"blue"}}}`, outcome: "conflict"},
		{name: "invalid", patch: `{"metadata":{"labels":{"$patch":"replace","team":"blue"}},"spec":{"containers":[{"name":"app","env":[{"$patch":"delete"}]}]}}`, outcome: "invalid"},
	}
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			var rows []strategicReplaceTrace
			if binary == "upstream" {
				for _, tc := range cases {
					rows = append(rows, tc.upstream(t))
				}
			} else {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--fake-strategic-replace")
				cmd.Env = []string{"PATH=", "HOME=" + t.TempDir(), "KUBECONFIG="}
				out, err := cmd.Output()
				if err != nil {
					t.Fatalf("fake strategic replacement: %v", err)
				}
				// Unknown fields would otherwise hide leaked directive markers.
				d := json.NewDecoder(bytes.NewReader(out))
				d.DisallowUnknownFields()
				if err := d.Decode(&rows); err != nil {
					t.Fatal(err)
				}
				if err := d.Decode(new(any)); err != io.EOF {
					t.Fatal("unexpected output after trace")
				}
			}
			if len(rows) != len(cases) {
				t.Fatalf("got %d rows, want %d", len(rows), len(cases))
			}
			for i, tc := range cases {
				t.Run(tc.name, func(t *testing.T) { tc.check(t, rows[i]) })
			}
		})
	}
}

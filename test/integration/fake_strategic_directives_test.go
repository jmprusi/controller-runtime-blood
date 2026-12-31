//go:build offline

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os/exec"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/watch"
)

// Feed the same raw strategic patches to each tracker. The outer ordering
// directive and a nested replacement apply to distinct associative lists.
func TestFakeStrategicDirectives(t *testing.T) {
	const mixed = `{
 "metadata":{"labels":{"$patch":"delete"}},
 "spec":{"$setElementOrder/containers":[{"name":"side"},{"name":"app"}],
 "containers":[{"name":"side","image":"v2"},{"name":"app","env":[{"$patch":"replace"},{"name":"NEW","value":"1"}]},{"name":"gone","$patch":"delete"}]}}`
	cases := []strategicReplaceCase{
		{name: "delete-labels", patch: `{"metadata":{"labels":{"$patch":"delete"}}}`, outcome: "ok"},
		{name: "absent-labels", patch: `{"metadata":{"annotations":{"changed":"yes"},"labels":{"$patch":"delete"}}}`, outcome: "ok", absent: true},
		{name: "absent-nested-map", patch: `{"spec":{"containers":[{"name":"app","image":"v2","securityContext":{"$patch":"delete"}}]}}`, outcome: "ok"},
		{name: "mixed", patch: mixed, outcome: "ok"},
		{name: "dry-run", patch: mixed, outcome: "ok", dryRun: true},
		{name: "stale", patch: `{"metadata":{"resourceVersion":"0","annotations":{"$patch":"delete"}}}`, outcome: "conflict"},
		{name: "invalid-sibling", patch: `{"metadata":{"annotations":{"$patch":"delete"}},"spec":{"containers":[{"name":"app","env":[{"$patch":"delete"}]}]}}`, outcome: "invalid"},
	}
	for _, host := range []string{"upstream", "bloodclient"} {
		t.Run(host, func(t *testing.T) {
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					var trace strategicReplaceTrace
					if host == "upstream" {
						trace = tc.upstream(t)
					} else {
						ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
						defer cancel()
						mode := "apply"
						if tc.absent {
							mode = "absent"
						} else if tc.dryRun {
							mode = "preview"
						}
						cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--fake-strategic-directives", mode)
						cmd.Env = []string{"PATH=", "HOME=" + t.TempDir(), "KUBECONFIG="}
						cmd.Stdin = strings.NewReader(tc.patch)
						out, err := cmd.Output()
						if err != nil {
							t.Fatalf("strategic directives: %v", err)
						}
						d := json.NewDecoder(bytes.NewReader(out))
						d.DisallowUnknownFields()
						if err := d.Decode(&trace); err != nil {
							t.Fatal(err)
						}
						if err := d.Decode(new(any)); err != io.EOF {
							t.Fatal("trailing data after trace")
						}
					}
					if tc.dryRun || tc.outcome != "ok" {
						tc.check(t, trace)
						return
					}
					seed := tc.seed()
					before := &trace.Before
					if before.Name != seed.Name || before.Namespace != seed.Namespace || before.Generation != seed.Generation || before.UID == "" || before.ResourceVersion == "" ||
						!equality.Semantic.DeepEqual(before.Spec, seed.Spec) || !equality.Semantic.DeepEqual(before.Labels, seed.Labels) || !equality.Semantic.DeepEqual(before.Annotations, seed.Annotations) {
						t.Fatal("wrong initial Pod contents or identity")
					}
					if trace.Outcome != "ok" || trace.Event == nil || trace.Type != watch.Modified || trace.After.ResourceVersion == "" || trace.After.ResourceVersion == before.ResourceVersion {
						t.Fatalf("expected a committed revision and one MODIFIED event, got %s/%s", trace.Outcome, trace.Type)
					}
					want := before.DeepCopy()
					want.ResourceVersion = trace.After.ResourceVersion
					switch tc.name {
					case "delete-labels":
						want.Labels = nil
					case "absent-labels":
						want.Annotations["changed"] = "yes"
					case "absent-nested-map":
						want.Spec.Containers[0].Image = "v2"
					case "mixed":
						want.Labels = nil
						rows := want.Spec.Containers
						rows[1].Image = "v2"
						rows[0].Env = []core.EnvVar{{Name: "NEW", Value: "1"}}
						want.Spec.Containers = []core.Container{rows[1], rows[0]}
					default:
						t.Fatal("missing directive expectation")
					}
					// An empty typed labels map may be omitted on serialization.
					for label, obj := range map[string]*core.Pod{"stored": &trace.After, "event": trace.Event} {
						if !equality.Semantic.DeepEqual(obj.ObjectMeta, want.ObjectMeta) || !equality.Semantic.DeepEqual(obj.Spec, want.Spec) || !equality.Semantic.DeepEqual(obj.Status, want.Status) {
							t.Fatalf("unexpected %s Pod: got %+v, want %+v", label, obj, want)
						}
					}
				})
			}
		})
	}
}

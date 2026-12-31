//go:build offline

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/watch"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type generatedInput struct {
	Name    string `json:"name"`
	Prefix  string `json:"prefix"`
	Typed   bool   `json:"typed"`
	Dry     bool   `json:"dry"`
	Rejects int    `json:"rejects"`
	Reason  string `json:"reason"`
}

type generatedTrace struct {
	Calls     []string         `json:"calls"`
	Reason    string           `json:"reason"`
	Created   *core.ConfigMap  `json:"created"`
	Loaded    *core.ConfigMap  `json:"loaded"`
	Event     *core.ConfigMap  `json:"event"`
	EventType watch.EventType  `json:"type"`
	Items     []core.ConfigMap `json:"items"`
}

// Inject collisions at commit time, after the client has assigned a name.
// Failures must not write any object or publish any events.
type generatedTracker struct {
	clienttesting.ObjectTracker
	input generatedInput
	calls []string
}

func (tr *generatedTracker) Create(gvr schema.GroupVersionResource, obj runtime.Object, ns string, opts ...metav1.CreateOptions) error {
	name := obj.(*core.ConfigMap).Name
	tr.calls = append(tr.calls, name)
	if len(tr.calls) <= tr.input.Rejects {
		switch tr.input.Reason {
		case "Conflict":
			return apierrors.NewConflict(gvr.GroupResource(), name, fmt.Errorf("non-collision"))
		case "Forbidden":
			return apierrors.NewForbidden(gvr.GroupResource(), name, fmt.Errorf("denied"))
		default:
			return apierrors.NewAlreadyExists(gvr.GroupResource(), name)
		}
	}
	return tr.ObjectTracker.Create(gvr, obj, ns, opts...)
}

func (in generatedInput) upstream(t *testing.T) generatedTrace {
	t.Helper()
	s := runtime.NewScheme()
	if err := core.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	tracker := &generatedTracker{ObjectTracker: clienttesting.NewObjectTracker(s, serializer.NewCodecFactory(s).UniversalDecoder()), input: in}
	api := fake.NewClientBuilder().WithScheme(s).WithObjectTracker(tracker).Build()
	ctx := t.Context()
	sub, err := api.Watch(ctx, &core.ConfigMapList{}, client.InNamespace("dev"))
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Stop()
	obj := &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: in.Name, GenerateName: in.Prefix, Namespace: "dev"}, Data: map[string]string{"value": "kept"}}
	var opts []client.CreateOption
	if in.Dry {
		opts = append(opts, client.DryRunAll)
	}
	var trace generatedTrace
	if err := api.Create(ctx, obj, opts...); err != nil {
		trace.Reason = string(apierrors.ReasonForError(err))
	} else if in.Dry {
		if obj.Name != "" || obj.ResourceVersion != "" {
			t.Fatal("dry run allocated a name or resource version")
		}
	} else {
		trace.Created = obj
		trace.Loaded = &core.ConfigMap{}
		if err := api.Get(ctx, client.ObjectKeyFromObject(obj), trace.Loaded); err != nil {
			t.Fatal(err)
		}
	}
	trace.Calls = tracker.calls
	var list core.ConfigMapList
	if err := api.List(ctx, &list, client.InNamespace("dev")); err != nil {
		t.Fatal(err)
	}
	trace.Items = list.Items
	select {
	case notice := <-sub.ResultChan():
		trace.EventType, trace.Event = notice.Type, notice.Object.(*core.ConfigMap)
	default:
	}
	quietWatch(t, sub)
	return trace
}

func (in generatedInput) blood(t *testing.T) generatedTrace {
	t.Helper()
	data, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--fake-generated")
	cmd.Env = []string{"PATH=", "HOME=" + t.TempDir(), "KUBECONFIG="}
	cmd.Stdin = bytes.NewReader(data)
	output, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	var trace generatedTrace
	if err := json.Unmarshal(output, &trace); err != nil {
		t.Fatal(err)
	}
	return trace
}

func TestFakeGenerated(t *testing.T) {
	for _, host := range []string{"upstream", "bloodclient"} {
		t.Run(host, func(t *testing.T) {
			for _, tc := range []struct {
				name   string
				input  generatedInput
				calls  int
				reason string
			}{
				{"ordinary", generatedInput{Prefix: "job-"}, 1, ""},
				{"typed", generatedInput{Prefix: "worker-", Typed: true}, 1, ""},
				{"explicit", generatedInput{Prefix: "unused-", Name: "chosen"}, 1, ""},
				{"long", generatedInput{Prefix: strings.Repeat("x", 77) + "-"}, 1, ""},
				{"dry-run", generatedInput{Prefix: "draft-", Dry: true}, 0, ""},
				{"missing", generatedInput{}, 0, "Invalid"},
				{"retry-typed", generatedInput{Prefix: "job-", Typed: true, Rejects: 6}, 7, ""},
				{"exhausted", generatedInput{Prefix: "job-", Rejects: 7}, 7, "AlreadyExists"},
				{"named-collision", generatedInput{Prefix: "unused-", Name: "taken", Rejects: 1}, 1, "AlreadyExists"},
				{"other-conflict", generatedInput{Prefix: "job-", Rejects: 1, Reason: "Conflict"}, 1, "Conflict"},
				{"forbidden", generatedInput{Prefix: "job-", Rejects: 1, Reason: "Forbidden"}, 1, "Forbidden"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					var got generatedTrace
					if host == "upstream" {
						got = tc.input.upstream(t)
					} else {
						got = tc.input.blood(t)
					}
					if len(got.Calls) != tc.calls || got.Reason != tc.reason {
						t.Fatalf("calls=%v reason=%q, want %d/%q", got.Calls, got.Reason, tc.calls, tc.reason)
					}
					for _, name := range got.Calls {
						if tc.input.Name != "" {
							if name != tc.input.Name {
								t.Fatalf("explicit name changed to %q", name)
							}
							continue
						}
						prefix := tc.input.Prefix[:min(58, len(tc.input.Prefix))]
						suffix, ok := strings.CutPrefix(name, prefix)
						if !ok || len(suffix) != 5 || strings.IndexFunc(suffix, func(c rune) bool { return !strings.ContainsRune("bcdfghjklmnpqrstvwxz2456789", c) }) >= 0 {
							t.Fatalf("unexpected generated name %q for prefix %q", name, tc.input.Prefix)
						}
					}
					if tc.reason != "" || tc.input.Dry {
						if len(got.Items) != 0 || got.Event != nil || got.Created != nil || got.Loaded != nil || got.EventType != "" {
							t.Fatal("rejected or dry-run create persisted or emitted an event")
						}
						return
					}
					obj := got.Created
					if obj == nil || obj.Name != got.Calls[len(got.Calls)-1] || obj.Namespace != "dev" || obj.GenerateName != tc.input.Prefix || obj.ResourceVersion == "" || obj.Data["value"] != "kept" {
						t.Fatalf("invalid create response %+v", obj)
					}
					if len(got.Items) != 1 || got.EventType != watch.Added {
						t.Fatalf("stored %d objects, event=%s", len(got.Items), got.EventType)
					}
					// The Go fake can leave UID empty. Verify each host keeps the same
					// identity, revision and complete payload across all observations.
					for label, row := range map[string]*core.ConfigMap{"get": got.Loaded, "list": &got.Items[0], "watch": got.Event} {
						if row == nil || !equality.Semantic.DeepEqual(obj.ObjectMeta, row.ObjectMeta) || !equality.Semantic.DeepEqual(obj.Data, row.Data) {
							t.Fatalf("%s mismatch: %+v, want %+v", label, row, obj)
						}
					}
				})
			}
		})
	}
}

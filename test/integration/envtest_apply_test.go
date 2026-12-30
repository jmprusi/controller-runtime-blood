//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Always supply intent, never a full GET response, to an SSA call. Only
// a status update includes the observed revision as a write precondition.
type applyIntent struct {
	version, kind, name, manager string
	desired                      map[string]any
	observed                     *unstructured.Unstructured
	dry, force, conflict         bool
}

func (in applyIntent) payload(ns string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{}}
	for k, v := range in.desired {
		u.Object[k] = v
	}
	u.SetAPIVersion(in.version)
	u.SetKind(in.kind)
	u.SetNamespace(ns)
	u.SetName(in.name)
	if in.observed != nil {
		u.SetResourceVersion(in.observed.GetResourceVersion())
	}
	return u
}

func (in applyIntent) upstream(ctx context.Context, c client.Client, obj *unstructured.Unstructured) error {
	intent := client.ApplyConfigurationFromUnstructured(obj)
	if in.observed != nil {
		opts := []client.SubResourceApplyOption{client.FieldOwner(in.manager)}
		if in.force {
			opts = append(opts, client.ForceOwnership)
		}
		if in.dry {
			opts = append(opts, client.DryRunAll)
		}
		return c.Status().Apply(ctx, intent, opts...)
	}
	opts := []client.ApplyOption{client.FieldOwner(in.manager)}
	if in.force {
		opts = append(opts, client.ForceOwnership)
	}
	if in.dry {
		opts = append(opts, client.DryRunAll)
	}
	return c.Apply(ctx, intent, opts...)
}

func (in applyIntent) execute(t *testing.T, ctx context.Context, c *testCluster, binary string, up client.Client) *unstructured.Unstructured {
	t.Helper()
	obj := in.payload(c.ns)
	if up != nil {
		err := in.upstream(ctx, up, obj)
		if in.conflict {
			if !apierrors.IsConflict(err) {
				t.Fatalf("expected upstream conflict, got %v", err)
			}
			return nil
		}
		checkAPI(t, err)
	} else {
		args := []string{"client", "in-cluster", "apply", in.version, in.kind, "--namespace=" + c.ns, "--name=" + in.name, "--field-manager=" + in.manager, "--field-validation=Strict"}
		if in.observed != nil {
			args = append(args, "--subresource=status")
		}
		if in.force {
			args = append(args, "--force")
		}
		if in.dry {
			args = append(args, "--dry-run")
		}
		raw, err := obj.MarshalJSON()
		checkAPI(t, err)
		cmd := c.command(ctx, binary, args...)
		if binary == "bloodclient" {
			// The independent Blood program receives only the owned fields.
			// Its client constructs the GVK, identity, status and revision.
			cmd = c.configured(ctx, binary)
			var fields any = in.desired
			var observed []byte
			if in.observed != nil {
				observed, err = in.observed.MarshalJSON()
				checkAPI(t, err)
				fields = in.desired["status"]
			}
			value, err := json.Marshal(fields)
			checkAPI(t, err)
			raw, err = json.Marshal(map[string]any{
				"ns": c.ns, "version": in.version, "kind": in.kind, "name": in.name,
				"manager": in.manager, "fields": string(value), "observed": string(observed),
				"force": in.force, "dry": in.dry,
			})
			checkAPI(t, err)
		}
		cmd.Stdin = bytes.NewReader(raw)
		data, err := cmd.CombinedOutput()
		if in.conflict {
			if err == nil || !strings.Contains(string(data), "409 Conflict") {
				t.Fatalf("expected conflict, got %v: %s", err, data)
			}
			return nil
		}
		if err != nil {
			t.Fatalf("apply %s by %s failed: %v: %s", in.kind, in.manager, err, data)
		}
		obj = &unstructured.Unstructured{}
		checkAPI(t, json.Unmarshal(data, obj))
	}
	if obj.GetKind() != in.kind || obj.GetAPIVersion() != in.version || obj.GetNamespace() != c.ns || obj.GetName() != in.name || obj.GetUID() == "" {
		t.Fatalf("unexpected apply response: %v", obj)
	}
	if !in.dry && obj.GetResourceVersion() == "" {
		t.Fatalf("missing revision on persisted %s", in.kind)
	}
	if in.observed != nil && obj.GetUID() != in.observed.GetUID() {
		t.Fatal("status changed object UID")
	}
	return obj
}

func TestKubernetesApply(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab, "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			c := provisionOperator(t, cfg, "apply-"+binary, rbac.PolicyRule{APIGroups: []string{"lab.example"}, Resources: []string{"greetings"}, Verbs: []string{"create"}})
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			var up client.Client
			if binary == "upstream" {
				var err error
				up, err = client.New(c.cfg, client.Options{})
				checkAPI(t, err)
			}
			send := func(in applyIntent) *unstructured.Unstructured { t.Helper(); return in.execute(t, ctx, c, binary, up) }
			configs := c.admin.CoreV1().ConfigMaps(c.ns)
			get := metav1.GetOptions{}
			a := applyIntent{version: "v1", kind: "ConfigMap", name: "owned", manager: "alpha", desired: map[string]any{"data": map[string]any{"message": "east", "retire": "yes"}}, dry: true}
			preview := send(a)
			if preview.GetResourceVersion() != "" {
				t.Fatalf("dry-run ConfigMap create invented a revision: %s", preview.GetResourceVersion())
			}
			if _, err := configs.Get(ctx, a.name, get); !apierrors.IsNotFound(err) {
				t.Fatalf("dry run persisted ConfigMap: %v", err)
			}
			a.dry = false
			initial := send(a)
			again := send(a)
			if again.GetResourceVersion() != initial.GetResourceVersion() {
				t.Fatal("identical apply rewrote resource")
			}
			b := a
			b.manager = "beta"
			b.desired = map[string]any{"data": map[string]any{"other": "keep"}}
			extra := send(b)
			b.desired = map[string]any{"data": map[string]any{"other": "keep", "message": "west"}}
			b.conflict = true
			send(b)
			b.conflict = false
			b.force, b.dry = true, true
			dry := send(b)
			if value, _, _ := unstructured.NestedString(dry.Object, "data", "message"); value != "west" {
				t.Fatal("dry run did not show transfer")
			}
			still, err := configs.Get(ctx, a.name, get)
			checkAPI(t, err)
			if still.ResourceVersion != extra.GetResourceVersion() || still.Data["message"] != "east" {
				t.Fatal("conflict or preview wrote data")
			}
			b.dry = false
			send(b)
			a.desired = map[string]any{"data": map[string]any{"after": "mine"}}
			send(a)
			stored, err := configs.Get(ctx, a.name, get)
			checkAPI(t, err)
			if len(stored.Data) != 3 || stored.Data["other"] != "keep" || stored.Data["message"] != "west" || stored.Data["after"] != "mine" || stored.UID != initial.GetUID() {
				t.Fatalf("unexpected fields after relinquishing ownership: %v", stored.Data)
			}
			managers := map[string]bool{}
			for _, mf := range stored.ManagedFields {
				if mf.Operation == metav1.ManagedFieldsOperationApply {
					managers[mf.Manager] = true
				}
			}
			if !managers["alpha"] || !managers["beta"] {
				t.Fatalf("missing field owners %v", managers)
			}

			// Two field managers applying the same value share ownership.
			// One omission leaves the other owner in place. The final
			// omission removes the now-unowned leaf.
			shared := applyIntent{version: "v1", kind: "ConfigMap", name: "shared", manager: "alpha",
				desired: map[string]any{"data": map[string]any{"joint": "x", "alpha": "one"}}}
			send(shared)
			other := shared
			other.manager = "beta"
			other.desired = map[string]any{"data": map[string]any{"joint": "x", "beta": "two"}}
			send(other)
			shared.desired = map[string]any{"data": map[string]any{"alpha": "one"}}
			retained := send(shared)
			if value, ok, _ := unstructured.NestedString(retained.Object, "data", "joint"); !ok || value != "x" {
				t.Fatal("first omission removed a shared field")
			}
			challenger := shared
			challenger.conflict = true
			challenger.dry = true
			challenger.desired = map[string]any{"data": map[string]any{"joint": "new"}}
			send(challenger)
			other.desired = map[string]any{"data": map[string]any{"beta": "two"}}
			removed := send(other)
			if _, ok, _ := unstructured.NestedString(removed.Object, "data", "joint"); ok {
				t.Fatal("last omission retained an unowned field")
			}

			root := applyIntent{version: "lab.example/v1", kind: "Greeting", name: "hello", manager: "author", desired: map[string]any{"spec": map[string]any{"message": "hello"}}, dry: true}
			proposed := send(root)
			if proposed.GetResourceVersion() != "" {
				t.Fatalf("dry-run Greeting create invented a revision: %s", proposed.GetResourceVersion())
			}
			if _, err := c.greetings.Get(ctx, root.name, get); !apierrors.IsNotFound(err) {
				t.Fatalf("dry run persisted Greeting: %v", err)
			}
			root.dry = false
			before := send(root)
			status := root
			status.manager = "observer"
			status.desired = map[string]any{"status": map[string]any{"ready": true, "reason": "Synced"}}
			status.observed = before
			root.desired = map[string]any{"spec": map[string]any{"message": "changed"}}
			current := send(root)
			status.conflict = true
			send(status)
			status.force = true
			send(status)
			status.force = false
			status.conflict = false
			status.observed = current
			status.dry = true
			send(status)
			check, err := c.greetings.Get(ctx, root.name, get)
			checkAPI(t, err)
			if check.GetResourceVersion() != current.GetResourceVersion() || check.Object["status"] != nil {
				t.Fatal("stale or dry-run status persisted")
			}
			status.dry = false
			ok := send(status)
			competing := status
			competing.manager = "other-observer"
			competing.observed = ok
			competing.desired = map[string]any{"status": map[string]any{"ready": false}}
			competing.conflict = true
			send(competing)
			competing.conflict = false
			competing.force = true
			final := send(competing)
			got, err := c.greetings.Get(ctx, root.name, get)
			checkAPI(t, err)
			if got.GetResourceVersion() != final.GetResourceVersion() || got.GetGeneration() != current.GetGeneration() {
				t.Fatal("status modified spec generation or returned the wrong revision")
			}
			message, _, _ := unstructured.NestedString(got.Object, "spec", "message")
			reason, _, _ := unstructured.NestedString(got.Object, "status", "reason")
			ready, present, err := unstructured.NestedBool(got.Object, "status", "ready")
			checkAPI(t, err)
			if message != "changed" || reason != "Synced" || !present || ready {
				t.Fatalf("incorrect final apply: %v", got)
			}
			owners := map[string]bool{}
			for _, mf := range got.GetManagedFields() {
				if mf.Operation == metav1.ManagedFieldsOperationApply {
					owners[fmt.Sprintf("%s/%s", mf.Manager, mf.Subresource)] = true
				}
			}
			if !owners["author/"] || !owners["observer/status"] || !owners["other-observer/status"] {
				t.Fatalf("incorrect status managers: %v", owners)
			}
			// Neither status writer should have acquired ownership of spec.
			root.desired = map[string]any{"spec": map[string]any{"message": "next"}}
			edited := send(root)
			if value, ok, _ := unstructured.NestedString(edited.Object, "spec", "message"); !ok || value != "next" {
				t.Fatal("spec writer could not edit its own field after status apply")
			}
			if value, ok, _ := unstructured.NestedString(edited.Object, "status", "reason"); !ok || value != "Synced" {
				t.Fatal("spec update changed an independently owned status field")
			}
		})
	}
}

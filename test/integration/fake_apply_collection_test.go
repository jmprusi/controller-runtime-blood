//go:build offline

package integration

import (
	"encoding/json"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	applyconfigurations "k8s.io/client-go/applyconfigurations"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// Use the Kubernetes schema, retaining omitted fields as absent in JSON.
// The fake does not run admission. In particular a missing protocol key
// may get a selector default without actually populating the object.
type applyCollection struct {
	client.WithWatch
	target *unstructured.Unstructured
}

func newApplyCollection(kind string) applyCollection {
	s := runtime.NewScheme()
	gv := corev1.SchemeGroupVersion
	obj := &unstructured.Unstructured{}
	s.AddKnownTypeWithName(gv.WithKind(kind), obj)
	s.AddKnownTypeWithName(gv.WithKind(kind+"List"), &unstructured.UnstructuredList{})
	obj.SetGroupVersionKind(gv.WithKind(kind))
	obj.SetName("sample")
	if kind != "Node" {
		obj.SetNamespace("dev")
	}
	c := fake.NewClientBuilder().WithScheme(s).WithTypeConverters(applyconfigurations.NewTypeConverter(scheme.Scheme)).WithReturnManagedFields().Build()
	return applyCollection{c, obj}
}

func (c applyCollection) apply(t *testing.T, manager, spec string, force, dry bool) error {
	t.Helper()
	base := c.target.DeepCopy()
	meta, err := json.Marshal(base.Object["metadata"])
	if err != nil {
		t.Fatal(err)
	}
	body := []byte(`{"apiVersion":"v1","kind":"` + base.GetKind() + `","metadata":` + string(meta) + `,"spec":` + spec + `}`)
	opts := client.PatchOptions{FieldManager: manager, Force: &force}
	if dry {
		opts.DryRun = []string{"All"}
	}
	return c.Patch(t.Context(), base, client.RawPatch(types.ApplyPatchType, body), &opts)
}
func (c applyCollection) put(t *testing.T, manager, spec string) {
	t.Helper()
	if err := c.apply(t, manager, spec, false, false); err != nil {
		t.Fatal(err)
	}
}
func (c applyCollection) verify(t *testing.T, spec string, owned map[string]string) string {
	t.Helper()
	obj := c.target.DeepCopy()
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(obj), obj); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(obj.Object["spec"])
	if err != nil || string(data) != spec {
		t.Fatalf("spec %s expected %s (%v)", data, spec, err)
	}
	// Restrict assertions to the registered paths. The upstream fake also
	// inserts null status and metadata fields unrelated to the list policy.
	got := map[string]any{}
	want := map[string]any{}
	for _, entry := range obj.GetManagedFields() {
		var fields map[string]any
		if err := json.Unmarshal(entry.FieldsV1.Raw, &fields); err != nil {
			t.Fatal(err)
		}
		if paths, ok := fields["f:spec"].(map[string]any); ok {
			delete(paths, ".")
			if len(paths) > 0 {
				got[string(entry.Operation)+"/"+entry.Manager] = paths
			}
		}
	}
	for manager, raw := range owned {
		var paths map[string]any
		if err := json.Unmarshal([]byte(raw), &paths); err != nil {
			t.Fatal(err)
		}
		want[manager] = paths
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ownership %#v want %#v", got, want)
	}
	return obj.GetResourceVersion()
}

func TestFakeApplyCollection(t *testing.T) {
	const tcp = `{"ports":[{"name":"web","port":80,"protocol":"TCP"}]}`
	const udp = `{"ports":[{"name":"other","port":80,"protocol":"UDP"}]}`
	const both = `{"ports":[{"name":"web","port":80,"protocol":"TCP"},{"name":"other","port":80,"protocol":"UDP"}]}`
	const changed = `{"ports":[{"protocol":"TCP","port":80,"name":"changed"}]}`
	const tcpOwner = `{"f:ports":{"k:{\"port\":80,\"protocol\":\"TCP\"}":{".":{},"f:name":{},"f:port":{},"f:protocol":{}}}}`
	const tcpIdentity = `{"f:ports":{"k:{\"port\":80,\"protocol\":\"TCP\"}":{".":{},"f:port":{},"f:protocol":{}}}}`
	const udpOwner = `{"f:ports":{"k:{\"port\":80,\"protocol\":\"UDP\"}":{".":{},"f:name":{},"f:port":{},"f:protocol":{}}}}`
	t.Run("composite-siblings-force-and-preview", func(t *testing.T) {
		c := newApplyCollection("Service")
		c.put(t, "alpha", tcp)
		c.put(t, "beta", udp)
		owners := map[string]string{"Apply/alpha": tcpOwner, "Apply/beta": udpOwner}
		rv := c.verify(t, both, owners)
		if err := c.apply(t, "beta", changed, false, false); !apierrors.IsConflict(err) {
			t.Fatalf("missing conflict %v", err)
		}
		// Upstream skips dry-run execution; only non-persistence is comparable.
		if err := c.apply(t, "beta", changed, true, true); err != nil {
			t.Fatal(err)
		}
		if c.verify(t, both, owners) != rv {
			t.Fatal("failed or dry run write changed the revision")
		}
		if err := c.apply(t, "beta", changed, true, false); err != nil {
			t.Fatal(err)
		}
		const after = `{"ports":[{"name":"changed","port":80,"protocol":"TCP"}]}`
		c.verify(t, after, map[string]string{"Apply/alpha": tcpIdentity, "Apply/beta": tcpOwner})
		c.put(t, "alpha", `{}`)
		c.verify(t, after, map[string]string{"Apply/beta": tcpOwner})
	})
	t.Run("co-owners-and-last-release", func(t *testing.T) {
		c := newApplyCollection("Service")
		c.put(t, "alpha", tcp)
		c.put(t, "beta", tcp)
		c.verify(t, tcp, map[string]string{"Apply/alpha": tcpOwner, "Apply/beta": tcpOwner})
		c.put(t, "alpha", `{}`)
		c.verify(t, tcp, map[string]string{"Apply/beta": tcpOwner})
		c.put(t, "beta", `{"ports":[]}`)
		// Native fake keeps the explicitly supplied empty spec map. Both remove the last list.
		c.verify(t, "null", nil)
	})
	t.Run("duplicate-and-wrong-type-are-atomic", func(t *testing.T) {
		c := newApplyCollection("Service")
		c.put(t, "alpha", tcp)
		for _, bad := range []string{
			`{"ports":[{"port":80,"protocol":"TCP"},{"protocol":"TCP","port":80}]}`,
			`{"ports":[{"port":"80","protocol":"TCP"}]}`,
			`{"ports":[{"port":80,"protocol":true}]}`,
		} {
			if err := c.apply(t, "beta", bad, true, false); err == nil {
				t.Fatalf("accepted %s", bad)
			}
			c.verify(t, tcp, map[string]string{"Apply/alpha": tcpOwner})
		}
	})
	t.Run("default-key-only-in-upstream-selector", func(t *testing.T) {
		c := newApplyCollection("Service")
		c.put(t, "alpha", `{"ports":[{"port":80,"name":"web"}]}`)
		c.verify(t, `{"ports":[{"name":"web","port":80}]}`, map[string]string{
			"Apply/alpha": `{"f:ports":{"k:{\"port\":80,\"protocol\":\"TCP\"}":{".":{},"f:name":{},"f:port":{}}}}`,
		})
	})
	t.Run("ordinary-patch-transfers-only-the-edited-leaf", func(t *testing.T) {
		c := newApplyCollection("Service")
		c.put(t, "alpha", tcp)
		patch := client.RawPatch(types.MergePatchType, []byte(`{"spec":`+changed+`}`))
		if err := c.Patch(t.Context(), c.target.DeepCopy(), patch, client.FieldOwner("editor")); err != nil {
			t.Fatal(err)
		}
		const after = `{"ports":[{"name":"changed","port":80,"protocol":"TCP"}]}`
		c.verify(t, after, map[string]string{"Apply/alpha": tcpIdentity,
			"Update/editor": `{"f:ports":{"k:{\"port\":80,\"protocol\":\"TCP\"}":{"f:name":{}}}}`,
		})
	})
	t.Run("nested-composite", func(t *testing.T) {
		c := newApplyCollection("Pod")
		c.put(t, "alpha", `{"containers":[{"name":"web","ports":[{"containerPort":80,"protocol":"TCP"}]}]}`)
		c.put(t, "beta", `{"containers":[{"name":"web","ports":[{"containerPort":80,"protocol":"UDP"}]}]}`)
		c.verify(t, `{"containers":[{"name":"web","ports":[{"containerPort":80,"protocol":"TCP"},{"containerPort":80,"protocol":"UDP"}]}]}`, map[string]string{
			"Apply/alpha": `{"f:containers":{"k:{\"name\":\"web\"}":{".":{},"f:name":{},"f:ports":{"k:{\"containerPort\":80,\"protocol\":\"TCP\"}":{".":{},"f:containerPort":{},"f:protocol":{}}}}}}`,
			"Apply/beta":  `{"f:containers":{"k:{\"name\":\"web\"}":{".":{},"f:name":{},"f:ports":{"k:{\"containerPort\":80,\"protocol\":\"UDP\"}":{".":{},"f:containerPort":{},"f:protocol":{}}}}}}`,
		})
	})
	t.Run("scalar-set-shared-omission-and-duplicates", func(t *testing.T) {
		c := newApplyCollection("Node")
		const first = `{"podCIDRs":["10.1.0.0/16","10.2.0.0/16"]}`
		const second = `{"podCIDRs":["10.2.0.0/16","10.3.0.0/16"]}`
		const a = `{"f:podCIDRs":{"v:\"10.1.0.0/16\"":{},"v:\"10.2.0.0/16\"":{}}}`
		const b = `{"f:podCIDRs":{"v:\"10.2.0.0/16\"":{},"v:\"10.3.0.0/16\"":{}}}`
		c.put(t, "alpha", first)
		c.put(t, "beta", second)
		c.verify(t, `{"podCIDRs":["10.1.0.0/16","10.2.0.0/16","10.3.0.0/16"]}`, map[string]string{"Apply/alpha": a, "Apply/beta": b})
		c.put(t, "alpha", `{}`)
		c.verify(t, second, map[string]string{"Apply/beta": b})
		for _, bad := range []string{`{"podCIDRs":["dup","dup"]}`, `{"podCIDRs":[{}]}`, `{"podCIDRs":[false]}`} {
			if err := c.apply(t, "beta", bad, true, false); err == nil {
				t.Fatalf("accepted %s", bad)
			}
		}
		c.verify(t, second, map[string]string{"Apply/beta": b})
		c.put(t, "beta", `{"podCIDRs":[]}`)
		// Native fake keeps the explicitly supplied empty spec map. Both remove the last list.
		c.verify(t, "null", nil)
	})
}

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

func applyListPod() *unstructured.Unstructured {
	p := &unstructured.Unstructured{}
	p.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Pod"))
	p.SetName("sample")
	p.SetNamespace("dev")
	return p
}

// Preserve exactly the supplied JSON, including omitted struct fields. Use
// the pinned Kubernetes converter for the real associative-list schema.
func podApplyStore() client.WithWatch {
	s := runtime.NewScheme()
	s.AddKnownTypeWithName(corev1.SchemeGroupVersion.WithKind("Pod"), applyListPod())
	s.AddKnownTypeWithName(corev1.SchemeGroupVersion.WithKind("PodList"), &unstructured.UnstructuredList{})
	return fake.NewClientBuilder().WithScheme(s).WithTypeConverters(
		applyconfigurations.NewTypeConverter(scheme.Scheme)).WithReturnManagedFields().Build()
}

func patchPodList(t *testing.T, c client.WithWatch, manager, spec string, force, dry bool) error {
	t.Helper()
	raw := []byte(`{"apiVersion":"v1","kind":"Pod","metadata":{"name":"sample","namespace":"dev"},"spec":` + spec + `}`)
	opts := client.PatchOptions{FieldManager: manager, Force: &force}
	if dry {
		opts.DryRun = []string{"All"}
	}
	return c.Patch(t.Context(), applyListPod(), client.RawPatch(types.ApplyPatchType, raw), &opts)
}

func verifyPodLists(t *testing.T, c client.WithWatch, containers string, ownership map[string]string) string {
	t.Helper()
	pod := applyListPod()
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(pod), pod); err != nil {
		t.Fatal(err)
	}
	var expected []any
	if err := json.Unmarshal([]byte(containers), &expected); err != nil {
		t.Fatal(err)
	}
	actual, _, err := unstructured.NestedSlice(pod.Object, "spec", "containers")
	if err != nil || !reflect.DeepEqual(actual, expected) {
		t.Fatalf("containers got %#v %v want %#v", actual, err, expected)
	}
	// Scope the assertion to the list tree. The upstream fake injects null
	// status and a field set for it even on a write to the main resource.
	owners := map[string]any{}
	for _, field := range pod.GetManagedFields() {
		var tree map[string]any
		if err := json.Unmarshal(field.FieldsV1.Raw, &tree); err != nil {
			t.Fatal(err)
		}
		rows, exists, err := unstructured.NestedMap(tree, "f:spec", "f:containers")
		if err != nil {
			t.Fatal(err)
		}
		if !exists {
			continue
		}
		if field.Operation != "Apply" || field.FieldsType != "FieldsV1" || owners[field.Manager] != nil {
			t.Fatalf("unexpected owner %+v", field)
		}
		owners[field.Manager] = rows
	}
	wanted := map[string]any{}
	for manager, raw := range ownership {
		var tree map[string]any
		if err := json.Unmarshal([]byte(raw), &tree); err != nil {
			t.Fatal(err)
		}
		wanted[manager] = tree
	}
	if !reflect.DeepEqual(owners, wanted) {
		t.Fatalf("ownership got %#v want %#v", owners, wanted)
	}
	return pod.GetResourceVersion()
}

func TestFakeApplyLists(t *testing.T) {
	const web = `{"containers":[{"name":"web","image":"one","env":[{"name":"A","value":"1"}]}]}`
	const side = `{"containers":[{"name":"side","image":"two"}]}`
	const combined = `{"containers":[{"name":"web","env":[{"name":"B","value":"2"}]},{"name":"side","image":"two"}]}`
	const changed = `{"containers":[{"name":"web","image":"three","env":[{"name":"B","value":"2"}]}]}`
	const all = `[{"name":"web","image":"one","env":[{"name":"A","value":"1"},{"name":"B","value":"2"}]},{"name":"side","image":"two"}]`
	const a = `{"k:{\"name\":\"web\"}":{".":{},"f:name":{},"f:image":{},"f:env":{"k:{\"name\":\"A\"}":{".":{},"f:name":{},"f:value":{}}}}}`
	const b = `{"k:{\"name\":\"web\"}":{".":{},"f:name":{},"f:env":{"k:{\"name\":\"B\"}":{".":{},"f:name":{},"f:value":{}}}},"k:{\"name\":\"side\"}":{".":{},"f:image":{},"f:name":{}}}`
	const left = `{"k:{\"name\":\"web\"}":{".":{},"f:name":{},"f:env":{"k:{\"name\":\"A\"}":{".":{},"f:name":{},"f:value":{}}}}}`
	const right = `{"k:{\"name\":\"web\"}":{".":{},"f:name":{},"f:image":{},"f:env":{"k:{\"name\":\"B\"}":{".":{},"f:name":{},"f:value":{}}}}}`
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}

	t.Run("nested-siblings-conflict-force-and-omission", func(t *testing.T) {
		c := podApplyStore()
		must(t, patchPodList(t, c, "alpha", web, false, false))
		must(t, patchPodList(t, c, "beta", side, false, false))
		must(t, patchPodList(t, c, "beta", combined, false, false))
		owners := map[string]string{"alpha": a, "beta": b}
		rv := verifyPodLists(t, c, all, owners)
		for _, raw := range []string{changed, `{"containers":[{"name":"web","env":[{"name":"A","value":"new"}]}]}`} {
			if err := patchPodList(t, c, "beta", raw, false, false); !apierrors.IsConflict(err) {
				t.Fatalf("expected conflict: %v", err)
			}
		}
		// Pinned fake skips dry runs. Check persistence, not its empty reply.
		must(t, patchPodList(t, c, "beta", changed, true, true))
		if verifyPodLists(t, c, all, owners) != rv {
			t.Fatal("preview or failed write changed the revision")
		}
		must(t, patchPodList(t, c, "beta", changed, true, false))
		verifyPodLists(t, c, `[{"name":"web","image":"three","env":[{"name":"A","value":"1"},{"name":"B","value":"2"}]}]`, map[string]string{"alpha": left, "beta": right})
		must(t, patchPodList(t, c, "alpha", `{}`, false, false))
		verifyPodLists(t, c, `[{"name":"web","image":"three","env":[{"name":"B","value":"2"}]}]`, map[string]string{"beta": right})
	})
	t.Run("co-owners-and-last-release", func(t *testing.T) {
		c := podApplyStore()
		must(t, patchPodList(t, c, "alpha", web, false, false))
		must(t, patchPodList(t, c, "beta", web, false, false))
		rows := `[{"name":"web","image":"one","env":[{"name":"A","value":"1"}]}]`
		verifyPodLists(t, c, rows, map[string]string{"alpha": a, "beta": a})
		must(t, patchPodList(t, c, "alpha", `{}`, false, false))
		verifyPodLists(t, c, rows, map[string]string{"beta": a})
		must(t, patchPodList(t, c, "beta", `{"containers":[]}`, false, false))
		verifyPodLists(t, c, `null`, nil)
	})
	t.Run("bad-list-and-duplicate-keys-rejected-atomically", func(t *testing.T) {
		c := podApplyStore()
		must(t, patchPodList(t, c, "alpha", web, false, false))
		for _, bad := range []string{
			`{"containers":[{"name":"a"},{"name":"a"}]}`,
			`{"containers":[{"name":"web","env":[{"name":"dup"},{"name":"dup"}]}]}`,
			`{"containers":"invalid"}`,
			`{"containers":[{"name":true}]}`,
		} {
			if err := patchPodList(t, c, "alpha", bad, true, false); err == nil {
				t.Fatalf("accepted %s", bad)
			}
			verifyPodLists(t, c, `[{"name":"web","image":"one","env":[{"name":"A","value":"1"}]}]`, map[string]string{"alpha": a})
		}
	})
	t.Run("missing-key-upstream-fake-defaults-to-empty", func(t *testing.T) {
		// No API admission runs here. Native explicit-key policies reject
		// missing keys rather than silently synthesizing an empty identity.
		c := podApplyStore()
		must(t, patchPodList(t, c, "alpha", `{"containers":[{"image":"missing"}]}`, false, false))
		verifyPodLists(t, c, `[{"image":"missing"}]`, map[string]string{"alpha": `{"k:{\"name\":\"\"}":{".":{},"f:image":{}}}`})
	})
	t.Run("without-schema-the-same-list-is-atomic", func(t *testing.T) {
		c := managedClient(t, true, false)
		must(t, patchApply(t, c, "alpha", `{"spec":`+web+`}`, false, false, false))
		if err := patchApply(t, c, "beta", `{"spec":`+side+`}`, false, false, false); !apierrors.IsConflict(err) {
			t.Fatalf("expected atomic list conflict: %v", err)
		}
		checkManagedReads(t, c, map[string]string{"Apply/alpha": `{"f:spec":{".":{},"f:containers":{}}}`})
	})
}

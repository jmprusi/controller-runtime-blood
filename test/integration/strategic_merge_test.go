//go:build offline

package integration

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// The typed Go struct supplies strategic merge keys from struct tags. The
// native library uses explicit rules for the equivalent field paths.
func strategicPod() *corev1.Pod {
	return &corev1.Pod{
		TypeMeta:   metav1.TypeMeta{Kind: "Pod", APIVersion: "v1"},
		ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "dev", UID: "pod-uid", ResourceVersion: "7", Labels: map[string]string{"app": "demo", "old": "drop"}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{
			{Name: "app", Image: "v1", Args: []string{"old", "args"}, Env: []corev1.EnvVar{{Name: "Z", Value: "drop"}, {Name: "A", Value: "first"}, {Name: "C", Value: "keep"}, {Name: "B", Value: "drop"}}, Ports: []corev1.ContainerPort{{Name: "web", ContainerPort: 8080}, {Name: "debug", ContainerPort: 9000}}},
			{Name: "side", Image: "helper"},
			{Name: "gone", Image: "gone"},
		}},
	}
}

func strategicData(t *testing.T, before, after *corev1.Pod, lock bool, want string) []byte {
	t.Helper()
	var opts []client.MergeFromOption
	if lock {
		opts = append(opts, client.MergeFromWithOptimisticLock{})
	}
	patch := client.StrategicMergeFrom(before, opts...)
	if patch.Type() != types.StrategicMergePatchType {
		t.Fatalf("effective media: %s", patch.Type())
	}
	actual, err := patch.Data(after)
	if err != nil {
		t.Fatal(err)
	}
	canonical := func(raw []byte) any {
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		var value any
		if err := d.Decode(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	if !reflect.DeepEqual(canonical(actual), canonical([]byte(want))) {
		t.Fatalf("patch %s, expected %s", actual, want)
	}
	return actual
}

func applyStrategicData(t *testing.T, current *corev1.Pod, patch []byte) *corev1.Pod {
	t.Helper()
	raw, err := json.Marshal(current)
	if err != nil {
		t.Fatal(err)
	}
	merged, err := strategicpatch.StrategicMergePatch(raw, patch, corev1.Pod{})
	if err != nil {
		t.Fatal(err)
	}
	result := &corev1.Pod{}
	if err := json.Unmarshal(merged, result); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestStrategicMergeFrom(t *testing.T) {
	t.Run("nested-keyed-add-update-delete-order", func(t *testing.T) {
		old := strategicPod()
		next := old.DeepCopy()
		app := &next.Spec.Containers[0]
		app.Image = "v2"
		app.Env = []corev1.EnvVar{{Name: "C", Value: "keep"}, {Name: "NEW", Value: "added"}, {Name: "A", Value: "updated"}}
		delete(next.Labels, "old")
		next.Labels["team"] = "blue"
		next.Spec.Containers = []corev1.Container{next.Spec.Containers[1], *app, {Name: "init", Image: "new"}}
		body := strategicData(t, old, next, true, `{
            "metadata":{"resourceVersion":"7","labels":{"old":null,"team":"blue"}},
            "spec":{"$setElementOrder/containers":[{"name":"side"},{"name":"app"},{"name":"init"}],
                "containers":[
                    {"name":"app","image":"v2","$setElementOrder/env":[{"name":"C"},{"name":"NEW"},{"name":"A"}],
                     "env":[{"name":"NEW","value":"added"},{"name":"A","value":"updated"},{"$patch":"delete","name":"B"},{"$patch":"delete","name":"Z"}]},
                    {"name":"init","image":"new","resources":{}},
                    {"$patch":"delete","name":"gone"}]}}`)
		if got := applyStrategicData(t, old, body); !reflect.DeepEqual(got, next) {
			t.Fatalf("patched %+v", got)
		}
	})
	t.Run("order-only-needs-no-list-payload", func(t *testing.T) {
		old := strategicPod()
		next := old.DeepCopy()
		next.Spec.Containers[1], next.Spec.Containers[2] = next.Spec.Containers[2], next.Spec.Containers[1]
		patch := strategicData(t, old, next, false, `{"spec":{"$setElementOrder/containers":[{"name":"app"},{"name":"gone"},{"name":"side"}]}}`)
		if !reflect.DeepEqual(applyStrategicData(t, old, patch), next) {
			t.Fatal("order not applied")
		}
	})
	t.Run("integer-keys-and-atomic-args", func(t *testing.T) {
		old := strategicPod()
		next := old.DeepCopy()
		app := &next.Spec.Containers[0]
		app.Args = []string{"changed"}
		app.Ports = []corev1.ContainerPort{{Name: "metrics", ContainerPort: 9090}, {Name: "public", ContainerPort: 8080}}
		patch := strategicData(t, old, next, false, `{"spec":{
            "$setElementOrder/containers":[{"name":"app"},{"name":"side"},{"name":"gone"}],
            "containers":[{"name":"app","args":["changed"],"$setElementOrder/ports":[{"containerPort":9090},{"containerPort":8080}],
               "ports":[{"containerPort":9090,"name":"metrics"},{"containerPort":8080,"name":"public"},{"$patch":"delete","containerPort":9000}]}]}}`)
		if !reflect.DeepEqual(applyStrategicData(t, old, patch), next) {
			t.Fatal("keys or array wrong")
		}
	})
	t.Run("first-and-last-list-member", func(t *testing.T) {
		old := strategicPod()
		next := old.DeepCopy()
		next.Spec.Containers[0].Env = nil
		next.Spec.Containers[1].Env = []corev1.EnvVar{{Name: "A", Value: "first"}}
		patch := strategicData(t, old, next, false, `{"spec":{
            "$setElementOrder/containers":[{"name":"app"},{"name":"side"},{"name":"gone"}],
            "containers":[{"name":"app","env":null},{"name":"side","env":[{"name":"A","value":"first"}]}]}}`)
		if !reflect.DeepEqual(applyStrategicData(t, old, patch), next) {
			t.Fatal("omission/addition failed")
		}
	})
	t.Run("unlocked-leaves-concurrent-edits-intact", func(t *testing.T) {
		old := strategicPod()
		desired := old.DeepCopy()
		desired.Spec.Containers[0].Env[1].Value = "changed"
		patch := strategicData(t, old, desired, false, `{"spec":{
            "$setElementOrder/containers":[{"name":"app"},{"name":"side"},{"name":"gone"}],
            "containers":[{"name":"app","$setElementOrder/env":[{"name":"Z"},{"name":"A"},{"name":"C"},{"name":"B"}],"env":[{"name":"A","value":"changed"}]}]}}`)
		current := old.DeepCopy()
		current.ResourceVersion = "8"
		current.Labels["external"] = "present"
		current.Spec.Containers[0].Image = "concurrent"
		current.Spec.Containers[0].Env[2].Value = "dynamic"
		current.Spec.Containers[1].Image = "hotfix"
		current.Spec.Containers = append(current.Spec.Containers, corev1.Container{Name: "injected", Image: "sidecar"})
		expected := current.DeepCopy()
		expected.Spec.Containers[0].Env[1].Value = "changed"
		if !reflect.DeepEqual(applyStrategicData(t, current, patch), expected) {
			t.Fatal("lost unrelated concurrent edits")
		}
	})
	t.Run("optimistic-lock-and-no-op", func(t *testing.T) {
		old := strategicPod()
		strategicData(t, old, old.DeepCopy(), false, `{}`)
		strategicData(t, old, old.DeepCopy(), true, `{"metadata":{"resourceVersion":"7"}}`)
		if old.ResourceVersion != "7" {
			t.Fatal("mutated observation")
		}
		old.ResourceVersion = ""
		if _, err := client.StrategicMergeFrom(old, client.MergeFromWithOptimisticLock{}).Data(old.DeepCopy()); err == nil {
			t.Fatal("accepted missing revision")
		}
	})
}

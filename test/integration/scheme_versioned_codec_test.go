//go:build offline

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	beta "k8s.io/api/apps/v1beta1"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/conversion"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/runtime/serializer/protobuf"
)

// No generated defaults are installed by AddToScheme. Make both stages
// observable: a source default supplies absent replicas, conversion uses the
// resulting value, and a target default would overwrite that result.
func versionedCodecScheme(t *testing.T, defaultList bool) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{apps.AddToScheme, beta.AddToScheme} {
		if err := add(s); err != nil {
			t.Fatal(err)
		}
	}
	s.AddTypeDefaultingFunc(&beta.Deployment{}, func(obj any) {
		d := obj.(*beta.Deployment)
		if d.Spec.Replicas == nil {
			d.Spec.Replicas = new(int32(3))
		}
		d.Spec.MinReadySeconds++
	})
	if defaultList {
		s.AddTypeDefaultingFunc(&beta.DeploymentList{}, func(obj any) {
			list := obj.(*beta.DeploymentList)
			for i := range list.Items {
				s.Default(&list.Items[i])
			}
		})
	}
	s.AddTypeDefaultingFunc(&apps.Deployment{}, func(obj any) {
		obj.(*apps.Deployment).Spec.MinReadySeconds = 99
	})
	convert := func(d *beta.Deployment, out *apps.Deployment) error {
		if d.Spec.Replicas == nil || d.Spec.MinReadySeconds != 1 {
			return fmt.Errorf("source was not defaulted exactly once")
		}
		out.ObjectMeta = d.ObjectMeta
		out.Spec.Replicas = d.Spec.Replicas
		out.Spec.MinReadySeconds = *d.Spec.Replicas + 10
		out.Spec.Template = d.Spec.Template
		out.Status.ObservedGeneration = d.Status.ObservedGeneration
		return nil
	}
	if err := s.AddConversionFunc(&beta.Deployment{}, &apps.Deployment{}, func(from, to any, _ conversion.Scope) error {
		return convert(from.(*beta.Deployment), to.(*apps.Deployment))
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.AddConversionFunc(&beta.DeploymentList{}, &apps.DeploymentList{}, func(from, to any, scope conversion.Scope) error {
		src, dst := from.(*beta.DeploymentList), to.(*apps.DeploymentList)
		dst.ListMeta = src.ListMeta
		for i := range src.Items {
			var item apps.Deployment
			if err := scope.Convert(&src.Items[i], &item); err != nil {
				return err
			}
			dst.Items = append(dst.Items, item)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return s
}

// UniversalDecoder defaults the registered collection, not each element
// independently. The matching list hook above mirrors generated traversal.
func TestSchemeListDefaultBoundary(t *testing.T) {
	s := versionedCodecScheme(t, false)
	decoder := serializer.NewCodecFactory(s).UniversalDecoder(beta.SchemeGroupVersion)
	raw := []byte(`{"apiVersion":"apps/v1beta1","kind":"DeploymentList","items":[{"metadata":{"name":"first"}}]}`)
	obj, err := runtime.Decode(decoder, raw)
	if err != nil {
		t.Fatal(err)
	}
	d := obj.(*beta.DeploymentList).Items[0]
	if d.Spec.Replicas != nil || d.Spec.MinReadySeconds != 0 {
		t.Fatal("unexpected automatic default traversal")
	}
}

func TestSchemeVersionedCodec(t *testing.T) {
	s := versionedCodecScheme(t, true)
	codec := serializer.NewCodecFactory(s).UniversalDecoder(apps.SchemeGroupVersion)
	binary := protobuf.NewSerializer(s, s)
	meta := metav1.ObjectMeta{Name: "demo", Namespace: "dev", UID: "first", ResourceVersion: "rv-7", Generation: 9007199254740993, Labels: map[string]string{"a.b/c": "ok"}}
	template := core.PodTemplateSpec{Spec: core.PodSpec{Containers: []core.Container{{Name: "main", Image: "fixture:v1"}}}}
	item := beta.Deployment{ObjectMeta: meta, Spec: beta.DeploymentSpec{Template: template}, Status: beta.DeploymentStatus{ObservedGeneration: 9223372036854775807}}
	second := item.DeepCopy()
	second.Name, second.UID, second.ResourceVersion = "another", "second", "rv-8"
	second.Spec.Replicas = new(int32(0))
	listMeta := metav1.ListMeta{ResourceVersion: "rv-9", Continue: "opaque+/=", RemainingItemCount: new(int64(9007199254740993))}
	list := &beta.DeploymentList{TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1beta1", Kind: "DeploymentList"}, ListMeta: listMeta, Items: []beta.Deployment{item, *second}}
	item.TypeMeta = metav1.TypeMeta{APIVersion: "apps/v1beta1", Kind: "Deployment"}
	converted := apps.Deployment{ObjectMeta: meta, Spec: apps.DeploymentSpec{Template: template, Replicas: new(int32(3)), MinReadySeconds: 13}, Status: apps.DeploymentStatus{ObservedGeneration: 9223372036854775807}}
	zero := converted.DeepCopy()
	zero.ObjectMeta = second.ObjectMeta
	zero.Spec.Replicas, zero.Spec.MinReadySeconds = new(int32(0)), 10
	wantList := &apps.DeploymentList{TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "DeploymentList"}, ListMeta: listMeta, Items: []apps.Deployment{converted, *zero}}
	converted.TypeMeta = metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"}
	same := converted.DeepCopy()
	same.Spec.MinReadySeconds = 99
	for _, host := range []string{"upstream", "bloodclient"} {
		t.Run(host, func(t *testing.T) {
			for _, tc := range []struct {
				name        string
				input, want runtime.Object
			}{
				{"object", &item, &converted},
				{"list", list, wantList},
				{"same-version", &converted, same},
				{"no-list-default", wantList, wantList},
			} {
				for _, format := range []string{"json", "protobuf"} {
					t.Run(tc.name+"/"+format, func(t *testing.T) {
						raw, err := json.Marshal(tc.input)
						if format == "protobuf" {
							raw, err = runtime.Encode(binary, tc.input)
						}
						if err != nil {
							t.Fatal(err)
						}
						var got runtime.Object
						if host == "upstream" {
							got, err = runtime.Decode(codec, raw)
							if err != nil {
								t.Fatal(err)
							}
						} else {
							ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
							defer cancel()
							cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--scheme-versioned")
							cmd.Env = []string{"PATH=", "HOME=" + t.TempDir(), "KUBECONFIG="}
							cmd.Stdin = bytes.NewReader(raw)
							output, err := cmd.Output()
							if err != nil {
								t.Fatal(err)
							}
							got, err = s.New(tc.want.GetObjectKind().GroupVersionKind())
							if err != nil {
								t.Fatal(err)
							}
							if err = json.Unmarshal(output, got); err != nil {
								t.Fatal(err)
							}
						}
						if !equality.Semantic.DeepEqual(got, tc.want) {
							actual, _ := json.Marshal(got)
							expected, _ := json.Marshal(tc.want)
							t.Fatalf("got %s, want %s", actual, expected)
						}
					})
				}
			}
		})
	}
}

// A list defaulter is registered per concrete type. It sees the source
// collection once, in place of (not alongside) previous traversal hooks.
func TestSchemeListDefault(t *testing.T) {
	for _, host := range []string{"upstream", "bloodclient"} {
		t.Run(host, func(t *testing.T) {
			for _, mode := range []string{"custom", "items-last", "empty", "custom-kind"} {
				formats := []string{"json", "protobuf"}
				if mode == "custom-kind" {
					formats = []string{"json"}
				} // No generated protobuf type for an application alias.
				for _, format := range formats {
					t.Run(mode+"/"+format, func(t *testing.T) {
						s := versionedCodecScheme(t, true)
						list := &beta.DeploymentList{
							TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1beta1", Kind: "DeploymentList"},
							ListMeta: metav1.ListMeta{ResourceVersion: "rv-7", Continue: "cursor", RemainingItemCount: new(int64(9007199254740993))},
						}
						if mode == "custom-kind" {
							list.Kind = "Inventory"
							s.AddKnownTypeWithName(beta.SchemeGroupVersion.WithKind(list.Kind), &beta.DeploymentList{})
						}
						if mode != "empty" {
							list.Items = []beta.Deployment{
								{ObjectMeta: metav1.ObjectMeta{Name: "one", UID: "a", ResourceVersion: "9"}},
								{ObjectMeta: metav1.ObjectMeta{Name: "two", UID: "b", ResourceVersion: "11"}, Spec: beta.DeploymentSpec{Replicas: new(int32(0))}},
							}
						}
						s.AddTypeDefaultingFunc(&apps.DeploymentList{}, func(obj any) { obj.(*apps.DeploymentList).Continue = "unexpected-target-default" })
						s.AddTypeDefaultingFunc(&beta.DeploymentList{}, func(obj any) { obj.(*beta.DeploymentList).Continue = "unexpected-earlier-default" })
						s.AddTypeDefaultingFunc(&beta.DeploymentList{}, func(obj any) {
							source := obj.(*beta.DeploymentList)
							source.Continue += "/custom"
							for i := range source.Items {
								spec := &source.Items[i].Spec
								if spec.Replicas == nil {
									spec.Replicas = new(int32(7))
								}
								spec.MinReadySeconds++
							}
						})
						if mode == "items-last" {
							s.AddTypeDefaultingFunc(&beta.DeploymentList{}, func(obj any) {
								source := obj.(*beta.DeploymentList)
								for i := range source.Items {
									s.Default(&source.Items[i])
								}
							})
						}
						raw, err := json.Marshal(list)
						if format == "protobuf" {
							raw, err = runtime.Encode(protobuf.NewSerializer(s, s), list)
						}
						if err != nil {
							t.Fatal(err)
						}
						want := &apps.DeploymentList{
							TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "DeploymentList"}, ListMeta: list.ListMeta,
						}
						count := int32(7)
						if mode == "items-last" {
							count = 3
						} else {
							want.Continue += "/custom"
						}
						if mode != "empty" {
							want.Items = []apps.Deployment{
								{ObjectMeta: list.Items[0].ObjectMeta, Spec: apps.DeploymentSpec{Replicas: &count, MinReadySeconds: count + 10}},
								{ObjectMeta: list.Items[1].ObjectMeta, Spec: apps.DeploymentSpec{Replicas: new(int32(0)), MinReadySeconds: 10}},
							}
						}
						var got runtime.Object
						if host == "upstream" {
							got, err = runtime.Decode(serializer.NewCodecFactory(s).UniversalDecoder(apps.SchemeGroupVersion), raw)
							if err != nil {
								t.Fatal(err)
							}
						} else {
							ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
							defer cancel()
							cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--scheme-list-default", mode)
							cmd.Env = []string{"PATH=", "HOME=" + t.TempDir(), "KUBECONFIG="}
							cmd.Stdin = bytes.NewReader(raw)
							output, err := cmd.Output()
							if err != nil {
								t.Fatal(err)
							}
							got = &apps.DeploymentList{}
							if err = json.Unmarshal(output, got); err != nil {
								t.Fatal(err)
							}
						}
						if !equality.Semantic.DeepEqual(got, want) {
							actual, _ := json.Marshal(got)
							expected, _ := json.Marshal(want)
							t.Fatalf("got %s, want %s", actual, expected)
						}
					})
				}
			}
		})
	}
}

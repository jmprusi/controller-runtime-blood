//go:build offline

package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"os/exec"
	"reflect"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	policy "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

type actionObservation struct {
	Calls     []string `json:"calls"`
	Allowed   bool     `json:"allowed"`
	Accepted  bool     `json:"accepted"`
	Code      int32    `json:"code"`
	Delay     int      `json:"delay"`
	WireCalls int      `json:"wireCalls"`
}

// Intercept transient operations with no persisted identity. A successful
// eviction is an acknowledgement, while a check returns an actual decision.
func upstreamActionReplies(t *testing.T) actionObservation {
	t.Helper()
	var out actionObservation
	wire := &operationWire{}
	gv := schema.GroupVersion{Group: "lab.example", Version: "v1"}
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{core.SchemeGroupVersion, gv})
	mapper.Add(core.SchemeGroupVersion.WithKind("Pod"), meta.RESTScopeNamespace)
	mapper.Add(gv.WithKind("Check"), meta.RESTScopeRoot)
	raw, err := client.NewWithWatch(&rest.Config{Host: "https://fixture.invalid", QPS: -1}, client.Options{Mapper: mapper, HTTPClient: &http.Client{Transport: wire}})
	if err != nil {
		t.Fatal(err)
	}
	api := interceptor.NewClient(raw, interceptor.Funcs{
		Create: func(_ context.Context, _ client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			input := obj.(*unstructured.Unstructured)
			verb, _, err := unstructured.NestedString(input.Object, "spec", "verb")
			if err != nil || verb != "observe" || input.GroupVersionKind() != gv.WithKind("Check") || input.GetName() != "" || input.GetNamespace() != "" {
				t.Fatal("check request changed")
			}
			out.Calls = append(out.Calls, "check:"+verb)
			input.Object["status"] = map[string]any{"allowed": true}
			return nil
		},
		SubResourceCreate: func(_ context.Context, _ client.Client, sub string, parent client.Object, obj client.Object, opts ...client.SubResourceCreateOption) error {
			pod := parent.(*core.Pod)
			ev := obj.(*policy.Eviction)
			args := (&client.SubResourceCreateOptions{}).ApplyOptions(opts)
			if sub != "eviction" || pod.Namespace != "dev" || ev.Name != pod.Name || ev.Namespace != pod.Namespace ||
				!reflect.DeepEqual(args.DryRun, []string{metav1.DryRunAll}) {
				t.Fatal("eviction request changed")
			}
			out.Calls = append(out.Calls, sub+":"+pod.Name)
			if pod.Name == "busy" {
				return apierrors.NewTooManyRequests("busy", 2)
			}
			return nil
		},
	})
	ctx := t.Context()
	request := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "lab.example/v1", "kind": "Check", "spec": map[string]any{"verb": "observe"}}}
	if err := api.Create(ctx, request); err != nil {
		t.Fatal(err)
	}
	allowed, found, err := unstructured.NestedBool(request.Object, "status", "allowed")
	if !found || err != nil || request.GetUID() != "" || request.GetResourceVersion() != "" {
		t.Fatal("unexpected action decision")
	}
	out.Allowed = allowed
	for _, name := range []string{"example", "busy"} {
		target := metav1.ObjectMeta{Name: name, Namespace: "dev"}
		err := api.SubResource("eviction").Create(ctx, &core.Pod{ObjectMeta: target}, &policy.Eviction{ObjectMeta: target}, client.DryRunAll)
		if name == "example" {
			if err != nil {
				t.Fatal(err)
			}
			out.Accepted = true
		} else {
			if !apierrors.IsTooManyRequests(err) {
				t.Fatalf("want 429, got %v", err)
			}
			out.Code = err.(apierrors.APIStatus).Status().Code
			out.Delay, _ = apierrors.SuggestsClientDelay(err)
		}
	}
	out.WireCalls = wire.calls
	return out
}

func TestOperationActionReplies(t *testing.T) {
	want := actionObservation{Calls: []string{"check:observe", "eviction:example", "eviction:busy"}, Allowed: true, Accepted: true, Code: 429, Delay: 2}
	for _, host := range []string{"upstream", "bloodclient"} {
		t.Run(host, func(t *testing.T) {
			var got actionObservation
			if host == "upstream" {
				got = upstreamActionReplies(t)
			} else {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--operation-actions")
				cmd.Env = []string{"PATH=", "HOME=" + t.TempDir(), "KUBECONFIG="}
				data, err := cmd.Output()
				if err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal(data, &got); err != nil {
					t.Fatal(err)
				}
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		})
	}
}

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

func TestCreateOrPatchWithUpstreamStatusOutcomes(t *testing.T) {
	const path = "/api/v1/namespaces/dev/pods/demo"
	const pod = `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"demo","namespace":"dev","uid":"original","resourceVersion":"%d","labels":{"source":"%s","kept":"yes"}},"status":{"phase":"%s","message":"kept"}}`
	for _, tc := range []struct {
		operation             PatchOperation
		create, patch, status bool
	}{
		{PatchCreated, true, false, false},
		{PatchUnchanged, false, false, false},
		{PatchUpdated, false, true, false},
		{PatchUpdatedStatusOnly, false, false, true},
		{PatchUpdatedStatus, false, true, true},
	} {
		t.Run(string(tc.operation), func(t *testing.T) {
			builder := fake.NewClientBuilder().WithStatusSubresource(&corev1.Pod{})
			live := fmt.Sprintf(pod, 7, "old", "Pending")
			if !tc.create {
				var initial corev1.Pod
				if err := json.Unmarshal([]byte(live), &initial); err != nil {
					t.Fatal(err)
				}
				builder.WithObjects(&initial)
			}
			target := "old"
			if tc.patch {
				target = "new"
			}
			phase := "Pending"
			if tc.status {
				phase = "Running"
			}
			obj := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "dev"}}
			want, err := controllerutil.CreateOrPatch(t.Context(), builder.Build(), obj, func() error {
				if obj.Labels == nil {
					obj.Labels = map[string]string{}
				}
				obj.Labels["source"] = target
				obj.Status.Phase = corev1.PodPhase(phase)
				return nil
			})
			if err != nil || PatchOperation(want) != tc.operation {
				t.Fatalf("upstream: %s %v", want, err)
			}
			get, patch, status, post := false, false, false, false
			rv := 7
			api := subresourceClient(func(req *http.Request) (*http.Response, error) {
				if req.Method == "GET" && !get && req.URL.Path == path {
					get = true
					if tc.create {
						return discoveryReply(404, ""), nil
					}
					return discoveryReply(200, live), nil
				}
				body, err := io.ReadAll(req.Body)
				if err != nil {
					t.Fatal(err)
				}
				switch {
				case req.Method == "POST" && tc.create && !post && req.URL.Path == strings.TrimSuffix(path, "/demo"):
					post = true
					if strings.Contains(string(body), "status") {
						t.Fatalf("status on create: %s", body)
					}
					return discoveryReply(201, live), nil
				case req.Method == "PATCH" && tc.patch && !patch && req.URL.Path == path:
					patch = true
					if string(body) != `{"metadata":{"labels":{"source":"new"},"resourceVersion":"7"}}` {
						t.Fatalf("main: %s", body)
					}
					rv++
					return discoveryReply(200, fmt.Sprintf(pod, rv, target, "Pending")), nil
				case req.Method == "PATCH" && tc.status && !status && req.URL.Path == path+"/status":
					status = true
					if string(body) != fmt.Sprintf(`{"metadata":{"resourceVersion":"%d"},"status":{"phase":"Running"}}`, rv) {
						t.Fatalf("status: %s", body)
					}
					rv++
					return discoveryReply(200, fmt.Sprintf(pod, rv, target, phase)), nil
				default:
					t.Fatalf("unexpected %s %s %s", req.Method, req.URL.Path, body)
					return nil, nil
				}
			})
			api.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
				{Name: "pods", Kind: "Pod", Namespaced: true}, {Name: "pods/status", Kind: "Pod", Namespaced: true, Verbs: []string{"patch"}},
			}})
			calls := 0
			got, err := api.CreateOrPatchWith(t.Context(), readerResource, "demo", func(observed *Object) (json.RawMessage, error) {
				calls++
				if observed.Name != "demo" || observed.Namespace != "dev" || (observed.UID == "") != tc.create {
					t.Fatalf("wrong observation: %v", observed)
				}
				observed.ResourceVersion = "private"
				observed.UID = "private"
				observed.Raw[0] = '?'
				return json.RawMessage(fmt.Sprintf(`{"metadata":{"labels":{"source":"%s"}},"status":{"phase":"%s","message":"kept"}}`, target, phase)), nil
			})
			if err != nil || got.Operation != tc.operation || calls != 1 || !get || patch != tc.patch || status != tc.status || post != tc.create {
				t.Fatalf("outcome: %+v %v", got, err)
			}
			if strings.TrimSpace(string(got.Object.Raw)) != fmt.Sprintf(pod, rv, target, phase) {
				t.Fatalf("wrong final observation %s", got.Object.Raw)
			}
		})
	}
}

func TestCreateOrPatchStatusDelta(t *testing.T) {
	want, err := childJSON([]byte(`{"obsolete":null,"nested":{"same":1e4,"array":[42,null],"exact":9007199254740993},"absent":{"key":null}}`))
	if err != nil {
		t.Fatal(err)
	}
	have, err := childJSON([]byte(`{"obsolete":true,"nested":{"same":10000,"array":[42,null,1],"exact":9007199254740992},"ignored":false}`))
	if err != nil {
		t.Fatal(err)
	}
	delta, changed, err := statusDelta(want, have)
	raw, _ := json.Marshal(delta)
	if err != nil || !changed || string(raw) != `{"nested":{"array":[42,null],"exact":9007199254740993},"obsolete":null}` {
		t.Fatalf("%s %v", raw, err)
	}
}

func TestCreateOrPatchWithCallbackFailure(t *testing.T) {
	get := 0
	api := subresourceClient(func(req *http.Request) (*http.Response, error) {
		get++
		if get > 1 || req.Method != "GET" {
			t.Fatalf("unexpected %s", req.Method)
		}
		return discoveryReply(404, ""), nil
	})
	api.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "pods", Kind: "Pod", Namespaced: true}}})
	abort := errors.New("stop")
	_, err := api.CreateOrPatchWith(t.Context(), readerResource, "demo", func(*Object) (json.RawMessage, error) { return nil, abort })
	if !errors.Is(err, abort) || get != 1 {
		t.Fatalf("unexpected result: %v", err)
	}
}

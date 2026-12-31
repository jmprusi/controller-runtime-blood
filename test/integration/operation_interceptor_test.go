//go:build offline

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

type operationTrace struct {
	Calls             []string `json:"calls"`
	Values            []string `json:"values"`
	Codes             []int32  `json:"codes"`
	RetryAfterSeconds int      `json:"retryAfterSeconds"`
	WireCalls         int      `json:"wireCalls"`
	Denied            bool     `json:"denied"`
}

// Only the delegated GET may reach this in-memory transport. In particular,
// neither a synthetic response nor a synthetic Status may replay a write.
type operationWire struct{ calls int }

func (w *operationWire) RoundTrip(req *http.Request) (*http.Response, error) {
	w.calls++
	if req.Method != "GET" || req.URL.RequestURI() != "/api/v1/namespaces/dev/configmaps/pass" {
		return nil, fmt.Errorf("unexpected delegation %s %s", req.Method, req.URL.RequestURI())
	}
	const body = `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"pass","namespace":"dev","uid":"uid-pass","resourceVersion":"23"},"data":{"value":"delegated"}}`
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
}

func upstreamOperationInterceptor(t *testing.T) operationTrace {
	t.Helper()
	ctx := t.Context()
	var trace operationTrace
	wire := &operationWire{}
	gv := schema.GroupVersion{Group: "lab.example", Version: "v1"}
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{core.SchemeGroupVersion, gv})
	mapper.Add(core.SchemeGroupVersion.WithKind("ConfigMap"), meta.RESTScopeNamespace)
	mapper.Add(gv.WithKind("Greeting"), meta.RESTScopeNamespace)
	raw, err := client.NewWithWatch(&rest.Config{Host: "https://fixture.invalid", QPS: -1}, client.Options{Mapper: mapper, HTTPClient: &http.Client{Transport: wire}})
	if err != nil {
		t.Fatal(err)
	}
	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: "dev", Name: name} }
	row := func(name, value string) core.ConfigMap {
		return core.ConfigMap{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "dev", UID: types.UID("uid-" + name), ResourceVersion: "23"},
			Data:       map[string]string{"value": value},
		}
	}
	const patchBody = `{"data":{"value":"desired"}}`
	const statusBody = `{"status":{"state":"desired"}}`
	checkPatch := func(obj client.Object, p client.Patch, name, body string) {
		t.Helper()
		data, err := p.Data(obj)
		if err != nil || p.Type() != types.MergePatchType || !bytes.Equal(data, []byte(body)) || client.ObjectKeyFromObject(obj) != key(name) {
			t.Fatalf("unexpected patch for %s", name)
		}
	}
	denied := errors.New("operation rejected")
	api := interceptor.NewClient(raw, interceptor.Funcs{
		Get: func(ctx context.Context, next client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if k.Namespace != "dev" {
				t.Fatal("lost GET namespace")
			}
			trace.Calls = append(trace.Calls, "get:"+k.Name)
			switch k.Name {
			case "read":
				*obj.(*core.ConfigMap) = row(k.Name, "external")
				return nil
			case "missing":
				return apierrors.NewNotFound(schema.GroupResource{Resource: "configmaps"}, k.Name)
			case "busy":
				return apierrors.NewTooManyRequests("busy", 3)
			case "denied":
				return denied
			default:
				return next.Get(ctx, k, obj, opts...)
			}
		},
		List: func(_ context.Context, _ client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			o := (&client.ListOptions{}).ApplyOptions(opts)
			if o.Namespace != "dev" || o.Limit != 1 {
				t.Fatal("lost LIST options")
			}
			trace.Calls = append(trace.Calls, "list:"+o.Continue)
			name, next := "first", "next"
			if o.Continue == "next" {
				name, next = "second", ""
			}
			*list.(*core.ConfigMapList) = core.ConfigMapList{
				TypeMeta: metav1.TypeMeta{Kind: "ConfigMapList", APIVersion: "v1"},
				ListMeta: metav1.ListMeta{Continue: next, ResourceVersion: "23"},
				Items:    []core.ConfigMap{row(name, name)},
			}
			return nil
		},
		Create: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.CreateOption) error {
			draft := obj.(*core.ConfigMap)
			if client.ObjectKeyFromObject(draft) != key("new") || draft.Data["value"] != "desired" {
				t.Fatal("lost create body")
			}
			trace.Calls = append(trace.Calls, "create:"+draft.Name)
			*draft = row(draft.Name, "created")
			return nil
		},
		Patch: func(_ context.Context, _ client.WithWatch, obj client.Object, p client.Patch, _ ...client.PatchOption) error {
			checkPatch(obj, p, "edit", patchBody)
			trace.Calls = append(trace.Calls, "patch:"+obj.GetName())
			*obj.(*core.ConfigMap) = row(obj.GetName(), "patched")
			return nil
		},
		SubResourcePatch: func(_ context.Context, _ client.Client, sub string, obj client.Object, p client.Patch, _ ...client.SubResourcePatchOption) error {
			checkPatch(obj, p, "sample", statusBody)
			if sub != "status" || obj.GetObjectKind().GroupVersionKind() != gv.WithKind("Greeting") {
				t.Fatal("lost status target")
			}
			trace.Calls = append(trace.Calls, "patch:"+sub)
			obj.SetResourceVersion("24")
			return unstructured.SetNestedField(obj.(*unstructured.Unstructured).Object, "ready", "status", "state")
		},
	})
	read := func(cm *core.ConfigMap, name string, err error) {
		t.Helper()
		if err != nil || client.ObjectKeyFromObject(cm) != key(name) || cm.ResourceVersion != "23" || cm.UID != types.UID("uid-"+name) {
			t.Fatalf("unexpected %s result: %v", name, err)
		}
		trace.Values = append(trace.Values, cm.Data["value"])
	}
	var cm core.ConfigMap
	read(&cm, "read", api.Get(ctx, key("read"), &cm))
	cursor := ""
	for _, name := range []string{"first", "second"} {
		var list core.ConfigMapList
		err := api.List(ctx, &list, client.InNamespace("dev"), client.Limit(1), client.Continue(cursor))
		if err != nil || len(list.Items) != 1 || list.ResourceVersion != "23" {
			t.Fatalf("invalid page %s: %v", name, err)
		}
		read(&list.Items[0], name, nil)
		cursor = list.Continue
	}
	if cursor != "" {
		t.Fatal("unexpected third page")
	}
	draft := core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "dev", Name: "new"}, Data: map[string]string{"value": "desired"}}
	read(&draft, "new", api.Create(ctx, &draft))
	edit := core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "dev", Name: "edit"}}
	read(&edit, "edit", api.Patch(ctx, &edit, client.RawPatch(types.MergePatchType, []byte(patchBody))))
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(gv.WithKind("Greeting"))
	obj.SetNamespace("dev")
	obj.SetName("sample")
	if err := api.Status().Patch(ctx, obj, client.RawPatch(types.MergePatchType, []byte(statusBody))); err != nil {
		t.Fatal(err)
	}
	state, ok, err := unstructured.NestedString(obj.Object, "status", "state")
	if !ok || err != nil || obj.GetResourceVersion() != "24" {
		t.Fatal("lost status acknowledgment")
	}
	trace.Values = append(trace.Values, state)
	for _, name := range []string{"missing", "busy"} {
		err := api.Get(ctx, key(name), &core.ConfigMap{})
		var status apierrors.APIStatus
		if !errors.As(err, &status) || name == "missing" && !apierrors.IsNotFound(err) || name == "busy" && !apierrors.IsTooManyRequests(err) {
			t.Fatalf("%s: wrong synthetic status %v", name, err)
		}
		trace.Codes = append(trace.Codes, status.Status().Code)
		if name == "busy" {
			trace.RetryAfterSeconds, _ = apierrors.SuggestsClientDelay(err)
		}
	}
	var delegated core.ConfigMap
	read(&delegated, "pass", api.Get(ctx, key("pass"), &delegated))
	trace.Denied = errors.Is(api.Get(ctx, key("denied"), &core.ConfigMap{}), denied)
	trace.WireCalls = wire.calls
	return trace
}

func TestOperationInterceptor(t *testing.T) {
	want := operationTrace{
		Calls:  []string{"get:read", "list:", "list:next", "create:new", "patch:edit", "patch:status", "get:missing", "get:busy", "get:pass", "get:denied"},
		Values: []string{"external", "first", "second", "created", "patched", "ready", "delegated"},
		Codes:  []int32{404, 429}, RetryAfterSeconds: 3, WireCalls: 1, Denied: true,
	}
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			var got operationTrace
			if binary == "upstream" {
				got = upstreamOperationInterceptor(t)
			} else {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--operation-interceptor")
				cmd.Env = []string{"PATH=", "HOME=" + t.TempDir(), "KUBECONFIG="}
				out, err := cmd.Output()
				if err != nil {
					t.Fatalf("operation interceptor: %v", err)
				}
				if err := json.Unmarshal(out, &got); err != nil {
					t.Fatal(err)
				}
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		})
	}
}

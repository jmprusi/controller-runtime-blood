//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	access "k8s.io/api/authorization/v1"
	autoscaling "k8s.io/api/autoscaling/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
)

// Register the custom parent for REST mapping only. The serializer uses
// the Scale type, so the parent itself needs no binary representation.
func mappedScaleClient(t *testing.T, cfg *rest.Config) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	checkAPI(t, autoscaling.AddToScheme(scheme))
	scheme.AddKnownTypeWithName(fleetKind, &watchedFleet{})
	metav1.AddToGroupVersion(scheme, fleetKind.GroupVersion())
	discovery := rest.CopyConfig(cfg)
	discovery.ContentType, discovery.AcceptContentTypes = runtime.ContentTypeJSON, runtime.ContentTypeJSON
	httpClient, err := rest.HTTPClientFor(discovery)
	checkAPI(t, err)
	mapper, err := apiutil.NewDynamicRESTMapper(discovery, httpClient)
	checkAPI(t, err)
	data := rest.CopyConfig(cfg)
	data.ContentType, data.AcceptContentTypes = runtime.ContentTypeProtobuf, protobufAccept
	api, err := client.New(data, client.Options{Mapper: mapper, Scheme: scheme, HTTPClient: httpClient})
	checkAPI(t, err)
	return api
}

type mappedScaleResponse struct {
	Code   int               `json:"code"`
	Reason string            `json:"reason"`
	Body   autoscaling.Scale `json:"body"`
}

func upstreamMappedScale(t *testing.T, ctx context.Context, api client.Client, ns, verb, body string, dry bool) mappedScaleResponse {
	t.Helper()
	parent := &watchedFleet{ObjectMeta: metav1.ObjectMeta{Name: "blue", Namespace: ns}}
	var scale autoscaling.Scale
	sr := api.SubResource("scale")
	var err error
	switch verb {
	case "get":
		err = sr.Get(ctx, parent, &scale)
	case "patch":
		err = sr.Patch(ctx, parent, client.RawPatch(types.MergePatchType, []byte(body)), client.WithSubResourceBody(&scale))
	case "update":
		checkAPI(t, json.Unmarshal([]byte(body), &scale))
		options := []client.SubResourceUpdateOption{client.WithSubResourceBody(&scale)}
		if dry {
			options = append(options, client.DryRunAll)
		}
		err = sr.Update(ctx, parent, options...)
	default:
		t.Fatal("invalid fixture verb")
	}
	if err != nil {
		var status apierrors.APIStatus
		if !errors.As(err, &status) {
			t.Fatal(err)
		}
		return mappedScaleResponse{Code: int(status.Status().Code), Reason: string(status.Status().Reason)}
	}
	return mappedScaleResponse{Code: 200, Body: scale}
}

func TestKubernetesProtobufMappedScale(t *testing.T) {
	cfg, _ := startControlPlane(t)
	installFleet(t, cfg)
	admin, err := dynamic.NewForConfig(cfg)
	checkAPI(t, err)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			c := createScopedOperator(t, cfg, "binding-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{fleetKind.Group}, Resources: []string{"fleets/scale"}, ResourceNames: []string{"blue"}, Verbs: []string{"get", "update", "patch"}},
			})
			awaitMetricsPermission(t, c.cfg, &access.ResourceAttributes{
				Group: fleetKind.Group, Resource: "fleets", Subresource: "scale", Namespace: c.ns, Name: "blue", Verb: "get",
			}, true)
			fleets := admin.Resource(fleetKind.GroupVersion().WithResource("fleets")).Namespace(c.ns)
			parent := newFleet()
			parent.SetName("blue")
			parent.Object["spec"] = map[string]any{"workers": map[string]any{"desired": int64(2)}, "keep": "yes"}
			parent, err := fleets.Create(ctx, parent, metav1.CreateOptions{})
			checkAPI(t, err)
			parent.Object["status"] = map[string]any{"available": int64(1), "selector": "app=blue"}
			parent, err = fleets.UpdateStatus(ctx, parent, metav1.UpdateOptions{})
			checkAPI(t, err)
			path := "/apis/scaling.example/v1/namespaces/" + c.ns + "/fleets/blue/scale"
			type request struct{ method, media, dry string }
			var mu sync.Mutex
			var sent []request
			var received []string
			_, front := proxyKubeconfigHooks(t, c, true, func(r *http.Request, op string) bool {
				if op != r.Method+" "+path {
					return false
				}
				if strings.ReplaceAll(r.Header.Get("Accept"), " ", "") != protobufAccept {
					t.Errorf("missing scale negotiation on %s", r.Method)
				}
				mu.Lock()
				defer mu.Unlock()
				sent = append(sent, request{r.Method, r.Header.Get("Content-Type"), r.URL.Query().Get("dryRun")})
				return false
			}, func(r *http.Response) {
				if r.Request.URL.Path != path {
					return
				}
				media, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
				mu.Lock()
				defer mu.Unlock()
				received = append(received, fmt.Sprintf("%d %s", r.StatusCode, media))
			})
			var api client.Client
			if binary == "upstream" {
				api = mappedScaleClient(t, front)
			}
			call := func(verb string, body []byte, dry bool) mappedScaleResponse {
				t.Helper()
				if api != nil {
					return upstreamMappedScale(t, ctx, api, c.ns, verb, string(body), dry)
				}
				input, err := json.Marshal(map[string]any{
					"version": "scaling.example/v1", "kind": "Fleet", "collection": "fleets",
					"ns": c.ns, "name": "blue", "subresource": "scale",
					"payloadVersion": "autoscaling/v1", "payloadKind": "Scale", "verb": verb, "body": string(body),
					"reads": true, "writes": true, "protobuf": true, "dry": dry,
				})
				checkAPI(t, err)
				cmd := c.configured(ctx, binary, "--protobuf-binding")
				cmd.Stdin = bytes.NewReader(input)
				out, err := cmd.Output()
				var response mappedScaleResponse
				if err != nil || json.Unmarshal(out, &response) != nil {
					t.Fatalf("%s binding failed (exit %v, output bytes %d)", verb, err, len(out))
				}
				return response
			}
			check := func(r mappedScaleResponse, n int32) {
				t.Helper()
				s := r.Body
				if r.Code != 200 || s.UID != parent.GetUID() || s.Name != parent.GetName() || s.Namespace != c.ns || s.ResourceVersion == "" ||
					s.Spec.Replicas != n || s.Status.Replicas != 1 || s.Status.Selector != "app=blue" {
					t.Fatalf("unexpected scale response %d %q, spec %d, status %d, selector %q", r.Code, r.Reason, s.Spec.Replicas, s.Status.Replicas, s.Status.Selector)
				}
			}
			first := call("get", nil, false)
			check(first, 2)
			write := first.Body
			write.TypeMeta = metav1.TypeMeta{APIVersion: "autoscaling/v1", Kind: "Scale"}
			write.Spec.Replicas = 4
			raw, err := json.Marshal(&write)
			checkAPI(t, err)
			check(call("update", raw, true), 4)
			patch := []byte(fmt.Sprintf(`{"metadata":{"resourceVersion":%q},"spec":{"replicas":5}}`, first.Body.ResourceVersion))
			check(call("patch", patch, false), 5)
			if stale := call("update", raw, false); stale.Code != 409 || stale.Reason != "Conflict" {
				t.Fatalf("expected stale update conflict, got %d %q", stale.Code, stale.Reason)
			}
			check(call("get", nil, false), 5)
			current, err := fleets.Get(ctx, parent.GetName(), metav1.GetOptions{})
			checkAPI(t, err)
			desired, _, _ := unstructured.NestedInt64(current.Object, "spec", "workers", "desired")
			kept, _, _ := unstructured.NestedString(current.Object, "spec", "keep")
			if desired != 5 || kept != "yes" {
				t.Fatal("stored Fleet lost desired or unrelated fields")
			}
			// A CRD accepts a binary Scale update but serves successful
			// subresource representations as JSON. Its conflict Status is
			// binary on this API version. Observe both without rewriting Accept.
			const pb, js = runtime.ContentTypeProtobuf, runtime.ContentTypeJSON
			mu.Lock()
			defer mu.Unlock()
			if !slices.Equal(sent, []request{{"GET", "", ""}, {"PUT", pb, "All"}, {"PATCH", string(types.MergePatchType), ""}, {"PUT", pb, ""}, {"GET", "", ""}}) ||
				!slices.Equal(received, []string{"200 " + js, "200 " + js, "200 " + js, "409 " + pb, "200 " + js}) {
				t.Fatalf("wire sequence %v, responses %v", sent, received)
			}
		})
	}
}

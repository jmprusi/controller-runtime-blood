package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer/protobuf"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
)

type bindingProbe struct {
	Version        string `json:"version"`
	Kind           string `json:"kind"`
	Collection     string `json:"collection"`
	Namespace      string `json:"ns"`
	Name           string `json:"name"`
	Subresource    string `json:"subresource"`
	PayloadVersion string `json:"payloadVersion"`
	PayloadKind    string `json:"payloadKind"`
	Verb           string `json:"verb"`
	Body           string `json:"body"`
	Reads          bool   `json:"reads"`
	Writes         bool   `json:"writes"`
	Protobuf       bool   `json:"protobuf"`
	Dry            bool   `json:"dry"`
}

type bindingReply struct {
	Code   int             `json:"code"`
	Reason string          `json:"reason"`
	Body   json.RawMessage `json:"body"`
}

const (
	bindingAccept   = runtime.ContentTypeProtobuf + "," + runtime.ContentTypeJSON
	bindingPath     = "/apis/scaling.example/v1"
	bindingIdentity = `"metadata":{"name":"demo","namespace":"dev","uid":"parent-uid","resourceVersion":"9007199254740993"}`
	bindingScale    = `{"apiVersion":"autoscaling/v1","kind":"Scale",` + bindingIdentity + `,"spec":{"replicas":3},"status":{"replicas":2,"selector":"app=demo"}}`
	bindingPreview  = `{"apiVersion":"coordination.k8s.io/v1","kind":"Lease",` + bindingIdentity + `,"spec":{"holderIdentity":"preview","leaseDurationSeconds":120}}`
	bindingMerge    = `{"metadata":{"resourceVersion":"9007199254740993"},"spec":{"replicas":4}}`
)

// Client-go lets the caller select the negotiated serializer independently
// of the request path. Check the caller's mapping against real discovery
// before constructing that request. This check is explicit application policy.
func upstreamBinding(ctx context.Context, host string, in bindingProbe) (bindingReply, error) {
	cfg := &rest.Config{Host: host, Proxy: http.ProxyURL(nil)}
	transport, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return bindingReply{}, err
	}
	dc, err := discovery.NewDiscoveryClientForConfigAndClient(cfg, transport)
	if err != nil {
		return bindingReply{}, err
	}
	list, err := dc.ServerResourcesForGroupVersionWithContext(ctx, in.Version)
	if err != nil {
		return bindingReply{}, err
	}
	verb := in.Verb
	if verb == "apply" {
		verb = "patch"
	}
	var parent, endpoint bool
	for _, item := range list.APIResources {
		if item.Name == in.Collection && item.Kind == in.Kind && item.Namespaced == (in.Namespace != "") {
			parent = true
		}
		if item.Name != in.Collection+"/"+in.Subresource {
			continue
		}
		if endpoint || !slices.Contains(item.Verbs, verb) || item.Namespaced != (in.Namespace != "") || item.Kind != in.PayloadKind ||
			(schema.GroupVersion{Group: item.Group, Version: item.Version}).String() != in.PayloadVersion {
			return bindingReply{}, nil
		}
		endpoint = true
	}
	if list.GroupVersion != in.Version || !parent || !endpoint {
		return bindingReply{}, nil
	}
	payload, err := schema.ParseGroupVersion(in.PayloadVersion)
	if err != nil {
		return bindingReply{}, err
	}
	cfg.GroupVersion = &payload
	cfg.NegotiatedSerializer = scheme.Codecs.WithoutConversion()
	cfg.ContentType, cfg.AcceptContentTypes = runtime.ContentTypeJSON, runtime.ContentTypeJSON
	if in.Protobuf && ((in.Verb == "update" && in.Writes) || (in.Verb != "update" && in.Reads)) {
		cfg.ContentType, cfg.AcceptContentTypes = runtime.ContentTypeProtobuf, bindingAccept
	}
	client, err := rest.RESTClientForConfigAndClient(cfg, transport)
	if err != nil {
		return bindingReply{}, err
	}
	var req *rest.Request
	switch in.Verb {
	case "get":
		req = client.Get()
	case "update":
		obj, _, err := scheme.Codecs.UniversalDeserializer().Decode([]byte(in.Body), nil, nil)
		if err != nil {
			return bindingReply{}, err
		}
		req = client.Put().Body(obj)
	case "patch":
		req = client.Patch(types.MergePatchType).Body([]byte(in.Body))
	case "apply":
		req = client.Patch(types.ApplyPatchType).Body([]byte(in.Body)).Param("fieldManager", "fixture")
	default:
		return bindingReply{}, errors.New("unhandled binding operation")
	}
	req.AbsPath("apis", in.Version, "namespaces", in.Namespace, in.Collection, in.Name, in.Subresource)
	if in.Dry {
		req.Param("dryRun", "All")
	}
	var reply bindingReply
	obj, err := req.Do(ctx).StatusCode(&reply.Code).Get()
	if err != nil {
		var status *apierrors.StatusError
		if errors.As(err, &status) {
			reply.Reason = string(status.ErrStatus.Reason)
			return reply, nil
		}
		return reply, err
	}
	// WithoutConversion strips TypeMeta from its typed result. Restore
	// the unique GVK of the actual decoded Go type, not one from the request.
	kinds, _, err := scheme.Scheme.ObjectKinds(obj)
	if err != nil || len(kinds) != 1 {
		return reply, errors.New("expected one registered payload kind")
	}
	obj.GetObjectKind().SetGroupVersionKind(kinds[0])
	reply.Body, err = json.Marshal(obj)
	return reply, err
}

func TestProtobufBindingUpstream(t *testing.T) { checkProtobufBinding(t, upstreamBinding) }

func compareBindingObject(t *testing.T, data []byte, expected string) {
	t.Helper()
	decoder := scheme.Codecs.UniversalDeserializer()
	got, gvk, err := decoder.Decode(data, nil, nil)
	if err != nil {
		t.Errorf("decode returned object: %v", err)
		return
	}
	want, expectedGVK, err := decoder.Decode([]byte(expected), nil, nil)
	if err != nil || *gvk != *expectedGVK || !equality.Semantic.DeepEqual(got, want) {
		t.Errorf("unexpected object for %v: got %#v want %#v (%v)", gvk, got, want, err)
	}
}

func checkProtobufBinding(t *testing.T, run func(context.Context, string, bindingProbe) (bindingReply, error)) {
	t.Helper()
	const binary = runtime.ContentTypeProtobuf
	const plain = runtime.ContentTypeJSON
	for _, tc := range []struct {
		test, verb              string
		reads, writes, protobuf bool
		accept, response        string
		code                    int
	}{
		{"scale-get", "get", true, false, true, bindingAccept, binary, 200},
		{"scale-put-dry", "update", false, true, true, bindingAccept, binary, 200},
		{"scale-merge", "patch", true, false, true, bindingAccept, binary, 200},
		{"scale-apply", "apply", true, true, true, bindingAccept, binary, 200},
		{"preview-get", "get", true, true, true, bindingAccept, binary, 200},
		{"preview-put", "update", true, true, true, bindingAccept, binary, 200},
		{"negotiated-json", "get", true, true, true, bindingAccept, plain, 200},
		{"negotiated-put-json", "update", true, true, true, bindingAccept, plain, 200},
		{"reads-only-put", "update", true, false, true, plain, plain, 200},
		{"writes-only-get", "get", false, true, true, plain, plain, 200},
		{"writes-only-patch", "patch", false, true, true, plain, plain, 200},
		{"mapping-disabled", "update", true, true, false, plain, plain, 200},
		{"preferences-off", "get", false, false, true, plain, plain, 200},
		{"conflict", "update", true, true, true, bindingAccept, binary, 409},
		{"unsupported", "update", false, true, true, bindingAccept, plain, 415},
		{"wrong-kind", "update", true, true, true, "", "", 0},
		{"wrong-version", "patch", true, true, true, "", "", 0},
		{"wrong-collection", "update", true, true, true, "", "", 0},
		{"wrong-scope", "get", true, true, true, "", "", 0},
		{"verb-not-advertised", "update", true, true, true, "", "", 0},
		{"ambiguous", "patch", true, true, true, "", "", 0},
	} {
		t.Run(tc.test, func(t *testing.T) {
			q := bindingProbe{Version: "scaling.example/v1", Kind: "Fleet", Collection: "fleets", Namespace: "dev", Name: "demo", Subresource: "scale",
				PayloadVersion: "autoscaling/v1", PayloadKind: "Scale", Verb: tc.verb, Reads: tc.reads, Writes: tc.writes, Protobuf: tc.protobuf}
			doc := bindingScale
			if strings.HasPrefix(tc.test, "preview-") {
				q.Subresource, q.PayloadVersion, q.PayloadKind = "preview", "coordination.k8s.io/v1", "Lease"
				doc = bindingPreview
			}
			api := metav1.APIResource{Name: "fleets/" + q.Subresource, Namespaced: true, Group: strings.Split(q.PayloadVersion, "/")[0], Version: "v1", Kind: q.PayloadKind, Verbs: metav1.Verbs{"get", "update", "patch"}}
			switch tc.test {
			case "wrong-kind":
				api.Kind = "Wrong"
			case "wrong-version":
				api.Version = "v2"
			case "wrong-collection":
				q.Collection = "others"
			case "wrong-scope":
				api.Namespaced = false
			case "verb-not-advertised":
				api.Verbs = metav1.Verbs{"get", "patch"}
			}
			resources := []metav1.APIResource{{Name: "fleets", Namespaced: true, Kind: "Fleet"}, api}
			if tc.test == "ambiguous" {
				resources = append(resources, api)
			}
			list := metav1.APIResourceList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "APIResourceList"}, GroupVersion: q.Version, APIResources: resources}
			path := bindingPath + "/namespaces/dev/fleets/demo/" + q.Subresource
			method, media := "GET", ""
			switch tc.verb {
			case "update":
				method, media, q.Body = "PUT", plain, doc
				if tc.accept == bindingAccept {
					media = binary
				}
				if tc.test == "scale-put-dry" {
					q.Dry = true
					path += "?dryRun=All"
				}
			case "patch":
				method, media, q.Body = "PATCH", string(types.MergePatchType), bindingMerge
			case "apply":
				method, media, q.Body = "PATCH", string(types.ApplyPatchType), doc
				path += "?fieldManager=fixture"
			}
			result := doc
			if tc.verb != "get" {
				result = strings.Replace(result, "9007199254740993", "9007199254740994", 1)
			}
			if tc.verb == "patch" {
				result = strings.Replace(result, `"replicas":3`, `"replicas":4`, 1)
			}
			var reason metav1.StatusReason
			if tc.code == 409 {
				reason = metav1.StatusReasonConflict
			}
			if tc.code == 415 {
				reason = metav1.StatusReasonUnsupportedMediaType
			}
			reply, _, err := scheme.Codecs.UniversalDeserializer().Decode([]byte(result), nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			if reason != "" {
				reply = &metav1.Status{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"}, Code: int32(tc.code), Reason: reason, Status: metav1.StatusFailure, Message: "write rejected"}
			}
			data, err := json.Marshal(reply)
			if tc.response == binary {
				data, err = runtime.Encode(protobuf.NewSerializer(scheme.Scheme, scheme.Scheme), reply)
			}
			if err != nil {
				t.Fatal(err)
			}
			var discovered, calls atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "GET" && r.URL.RequestURI() == bindingPath {
					discovered.Add(1)
					w.Header().Set("Content-Type", plain)
					_ = json.NewEncoder(w).Encode(list)
					return
				}
				if calls.Add(1) != 1 || tc.code == 0 || r.URL.RequestURI() != path || r.Method != method || r.Header.Get("Content-Type") != media || r.Header.Get("Accept") != tc.accept {
					t.Errorf("unexpected request %s %s type=%q accept=%q", r.Method, r.URL.RequestURI(), r.Header.Get("Content-Type"), r.Header.Get("Accept"))
					w.WriteHeader(400)
					return
				}
				raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<16))
				if err != nil {
					t.Error(err)
				}
				if method == "PUT" {
					if strings.HasPrefix(string(raw), "k8s\x00") != (media == binary) {
						t.Error("wrong wire encoding")
					}
					compareBindingObject(t, raw, doc)
				} else if string(raw) != q.Body {
					t.Errorf("%s unexpected body %s", method, raw)
				}
				w.Header().Set("Content-Type", tc.response)
				w.WriteHeader(tc.code)
				_, _ = w.Write(data)
			}))
			defer s.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			got, err := run(ctx, s.URL, q)
			if err != nil {
				t.Fatal(err)
			}
			wantCalls := int32(1)
			if tc.code == 0 {
				wantCalls = 0
			}
			if discovered.Load() != 1 || calls.Load() != wantCalls {
				t.Fatalf("expected discovery and %d operations, got %d + %d", wantCalls, discovered.Load(), calls.Load())
			}
			if got.Code != tc.code || got.Reason != string(reason) {
				t.Fatalf("got %d %q expected %d %q", got.Code, got.Reason, tc.code, reason)
			}
			if tc.code == 200 {
				compareBindingObject(t, got.Body, result)
			}
		})
	}
}

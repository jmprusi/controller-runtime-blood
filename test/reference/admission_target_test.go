package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	autoscaling "k8s.io/api/autoscaling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

var (
	scaleKind           = metav1.GroupVersionKind{Group: "autoscaling", Version: "v1", Kind: "Scale"}
	deploymentsResource = metav1.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
)

// controller-runtime decodes the submitted type. The handler is responsible
// for checking which REST resource and subresource sent that object.
func scaleAdmissionOracle(t *testing.T, body []byte) []byte {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := autoscaling.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	decoder := admission.NewDecoder(scheme)
	hook := admission.Webhook{Handler: admission.HandlerFunc(func(_ context.Context, req admission.Request) admission.Response {
		invalid := admission.Errored(http.StatusBadRequest, errors.New("invalid scale request"))
		if req.Kind != scaleKind || req.Resource != deploymentsResource || req.SubResource != "scale" || req.Operation != admissionv1.Update {
			return invalid
		}
		var old, next autoscaling.Scale
		if decoder.Decode(req, &next) != nil || decoder.DecodeRaw(req.OldObject, &old) != nil ||
			next.Spec.Replicas < 0 || old.Spec.Replicas < 0 {
			return invalid
		}
		if next.Spec.Replicas > 5 {
			return admission.Denied("replicas above limit")
		}
		return admission.Allowed(fmt.Sprintf("scale %d -> %d", old.Spec.Replicas, next.Spec.Replicas))
	})}
	req := httptest.NewRequest(http.MethodPost, "/scale", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	hook.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("transport status %d", rec.Code)
	}
	return rec.Body.Bytes()
}

type scaleAdmissionCase struct {
	name    string
	edit    func(*admissionv1.AdmissionRequest)
	code    int32
	message string
}

func scaleObject(replicas int32) runtime.RawExtension {
	return runtime.RawExtension{Raw: []byte(fmt.Sprintf(`{"apiVersion":"autoscaling/v1","kind":"Scale","metadata":{"name":"demo","namespace":"test","resourceVersion":"9007199254740993"},"spec":{"replicas":%d}}`, replicas))}
}

func scaleCases() []scaleAdmissionCase {
	const bad = "invalid scale request"
	return []scaleAdmissionCase{
		{"accepted", nil, 200, "scale 2 -> 4"},
		{"scale-to-zero", func(r *admissionv1.AdmissionRequest) { r.Object = scaleObject(0) }, 200, "scale 2 -> 0"},
		{"equivalent-original", func(r *admissionv1.AdmissionRequest) {
			r.RequestKind = &metav1.GroupVersionKind{Group: "extensions", Version: "v1beta1", Kind: "Scale"}
			r.RequestResource = &metav1.GroupVersionResource{Group: "extensions", Version: "v1beta1", Resource: "deployments"}
			r.RequestSubResource = "scale"
		}, 200, "scale 2 -> 4"},
		{"above-limit", func(r *admissionv1.AdmissionRequest) { r.Object = scaleObject(6) }, 403, "replicas above limit"},
		{"wrong-kind", func(r *admissionv1.AdmissionRequest) { r.Kind.Kind = "Deployment" }, 400, bad},
		{"wrong-group", func(r *admissionv1.AdmissionRequest) { r.Kind.Group = "apps" }, 400, bad},
		{"wrong-resource", func(r *admissionv1.AdmissionRequest) {
			r.RequestResource = &deploymentsResource
			r.Resource.Resource = "replicasets"
		}, 400, bad},
		{"wrong-parent-group", func(r *admissionv1.AdmissionRequest) { r.Resource.Group = "autoscaling" }, 400, bad},
		{"wrong-parent-version", func(r *admissionv1.AdmissionRequest) { r.Resource.Version = "v1beta1" }, 400, bad},
		{"missing-resource", func(r *admissionv1.AdmissionRequest) { r.Resource = metav1.GroupVersionResource{} }, 400, bad},
		{"wrong-subresource", func(r *admissionv1.AdmissionRequest) { r.SubResource = "status"; r.RequestSubResource = "scale" }, 400, bad},
		{"parent-only", func(r *admissionv1.AdmissionRequest) { r.SubResource = "" }, 400, bad},
		{"wrong-operation", func(r *admissionv1.AdmissionRequest) { r.Operation = admissionv1.Create }, 400, bad},
		{"wrong-new-object", func(r *admissionv1.AdmissionRequest) {
			r.Object.Raw = bytes.Replace(r.Object.Raw, []byte("Scale"), []byte("private-sentinel"), 1)
		}, 400, bad},
		{"wrong-old-object", func(r *admissionv1.AdmissionRequest) {
			r.OldObject.Raw = bytes.Replace(r.OldObject.Raw, []byte("autoscaling/v1"), []byte("apps/v1"), 1)
		}, 400, bad},
		{"missing-new-object", func(r *admissionv1.AdmissionRequest) { r.Object = runtime.RawExtension{} }, 400, bad},
		{"missing-old-object", func(r *admissionv1.AdmissionRequest) { r.OldObject = runtime.RawExtension{} }, 400, bad},
		{"negative", func(r *admissionv1.AdmissionRequest) { r.Object = scaleObject(-1) }, 400, bad},
	}
}

func scaleReview(t *testing.T, tc scaleAdmissionCase) []byte {
	t.Helper()
	dry := true
	req := &admissionv1.AdmissionRequest{UID: "opaque/1", Kind: scaleKind, Resource: deploymentsResource,
		SubResource: "scale", Namespace: "test", Name: "demo", Operation: admissionv1.Update,
		Object: scaleObject(4), OldObject: scaleObject(2), DryRun: &dry}
	req.UserInfo.Username = "private-sentinel"
	if tc.edit != nil {
		tc.edit(req)
	}
	body, err := json.Marshal(admissionv1.AdmissionReview{TypeMeta: metav1.TypeMeta{APIVersion: "admission.k8s.io/v1", Kind: "AdmissionReview"}, Request: req})
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func checkedScaleReview(t *testing.T, tc scaleAdmissionCase, data []byte) admissionv1.AdmissionReview {
	t.Helper()
	var result admissionv1.AdmissionReview
	if !decodeReview(data, &result) || result.APIVersion != "admission.k8s.io/v1" || result.Kind != "AdmissionReview" ||
		result.Request != nil || result.Response == nil || result.Response.Result == nil || bytes.Contains(data, []byte("private-sentinel")) {
		t.Fatal("invalid or unsafe admission response")
	}
	r := result.Response
	if r.UID != "opaque/1" || r.Result.Code != tc.code || r.Allowed != (tc.code == 200) || r.Result.Message != tc.message {
		t.Fatalf("UID=%q code=%d allowed=%t message=%q", r.UID, r.Result.Code, r.Allowed, r.Result.Message)
	}
	return result
}

func TestAdmissionTarget(t *testing.T) {
	for _, tc := range scaleCases() {
		t.Run(tc.name, func(t *testing.T) { checkedScaleReview(t, tc, scaleAdmissionOracle(t, scaleReview(t, tc))) })
	}
}

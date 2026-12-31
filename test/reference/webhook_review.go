package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"unicode/utf8"

	admission "k8s.io/api/admission/v1"
	extensions "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kjson "sigs.k8s.io/json"
)

func decodeReview(data []byte, target any) bool {
	if !utf8.Valid(data) {
		return false
	}
	errs, err := kjson.UnmarshalStrict(data, target, kjson.DisallowDuplicateFields)
	return err == nil && len(errs) == 0
}

func reviewReply(review any) (int, []byte) {
	data, err := json.Marshal(review)
	if err != nil {
		return http.StatusInternalServerError, nil
	}
	return http.StatusOK, data
}

// AdmissionWebhook decodes the v1 envelope and pins the response UID. The
// callback can inspect the original raw objects, user info and dry-run flag.
func AdmissionWebhook(body []byte, kind metav1.GroupVersionKind, plural string, decide func(*admission.AdmissionRequest) admission.AdmissionResponse) (int, []byte) {
	return (WebhookRequest{}).AdmissionWebhook(body, kind, plural, decide)
}

// AdmissionWebhook additionally sends the completed decision to the server's
// optional admission log. Rejected envelopes and invalid patches emit nothing.
func (request WebhookRequest) AdmissionWebhook(body []byte, kind metav1.GroupVersionKind, plural string, decide func(*admission.AdmissionRequest) admission.AdmissionResponse) (int, []byte) {
	return request.AdmissionWebhookWithLog(body, kind, plural, func(r *admission.AdmissionRequest, _ *AdmissionDecisionLog) admission.AdmissionResponse {
		return decide(r)
	})
}

// AdmissionWebhookWithLog invokes the constructor only after validating
// the request. The application may enrich or disable its pending decision log.
func (request WebhookRequest) AdmissionWebhookWithLog(body []byte, kind metav1.GroupVersionKind, plural string, decide func(*admission.AdmissionRequest, *AdmissionDecisionLog) admission.AdmissionResponse) (int, []byte) {
	var review admission.AdmissionReview
	if !decodeReview(body, &review) || review.APIVersion != "admission.k8s.io/v1" || review.Kind != "AdmissionReview" ||
		review.Request == nil || review.Response != nil {
		return http.StatusBadRequest, nil
	}
	r := review.Request
	resource := metav1.GroupVersionResource{Group: kind.Group, Version: kind.Version, Resource: plural}
	if r.UID == "" || r.Kind != kind || (r.Resource != (metav1.GroupVersionResource{}) && r.Resource != resource) {
		return http.StatusBadRequest, nil
	}
	switch r.Operation {
	case admission.Create, admission.Update:
		if len(r.Object.Raw) == 0 {
			return http.StatusBadRequest, nil
		}
	case admission.Delete:
	default:
		return http.StatusBadRequest, nil
	}
	version := kind.Version
	if kind.Group != "" {
		version = kind.Group + "/" + version
	}
	for _, object := range []runtime.RawExtension{r.Object, r.OldObject} {
		if len(object.Raw) != 0 {
			var meta metav1.TypeMeta
			if !decodeReview(object.Raw, &meta) || meta.APIVersion != version || meta.Kind != kind.Kind {
				return http.StatusBadRequest, nil
			}
		}
	}
	uid := r.UID
	log := request.admissions.start(string(uid), string(r.Operation), version, kind.Kind)
	defer log.Disable()
	answer := decide(r, log)
	answer.UID = uid
	if len(answer.Patch) != 0 {
		if !answer.Allowed || validateJSONPatch(answer.Patch) != nil {
			return http.StatusInternalServerError, nil
		}
		format := admission.PatchTypeJSONPatch
		answer.PatchType = &format
	} else {
		answer.PatchType = nil
	}
	code, data := reviewReply(admission.AdmissionReview{TypeMeta: review.TypeMeta, Response: &answer})
	if code == http.StatusOK {
		log.record(answer.Allowed, len(answer.Patch) != 0)
	}
	return code, data
}

// ConvertObject edits arbitrary raw JSON fields without losing the exact
// representation of numbers. The framework owns the version and identity.
type ConvertObject func(fields map[string]json.RawMessage, source, target string) error

func ConversionWebhook(body []byte, kind string, versions []string, convert ConvertObject) (int, []byte) {
	var review extensions.ConversionReview
	// Kubernetes may serialize a zero-valued response alongside the request.
	// Ignore it and build a fresh response using only request data.
	if !decodeReview(body, &review) || review.APIVersion != "apiextensions.k8s.io/v1" || review.Kind != "ConversionReview" ||
		review.Request == nil {
		return http.StatusBadRequest, nil
	}
	r := review.Request
	if r.UID == "" || r.DesiredAPIVersion == "" || r.Objects == nil {
		return http.StatusBadRequest, nil
	}
	reply := extensions.ConversionResponse{UID: r.UID, Result: metav1.Status{Status: metav1.StatusSuccess},
		ConvertedObjects: make([]runtime.RawExtension, 0, len(r.Objects))}
	failure := func(message string) (int, []byte) {
		reply.Result = metav1.Status{Status: metav1.StatusFailure, Message: message}
		reply.ConvertedObjects = []runtime.RawExtension{}
		return reviewReply(extensions.ConversionReview{TypeMeta: review.TypeMeta, Response: &reply})
	}
	if !slices.Contains(versions, r.DesiredAPIVersion) {
		return failure("unsupported target API version")
	}
	for i, item := range r.Objects {
		obj, err := convertReviewObject(item.Raw, kind, versions, r.DesiredAPIVersion, convert)
		if err != nil {
			return failure(fmt.Sprintf("object %d: %s", i, err))
		}
		reply.ConvertedObjects = append(reply.ConvertedObjects, runtime.RawExtension{Raw: obj})
	}
	return reviewReply(extensions.ConversionReview{TypeMeta: review.TypeMeta, Response: &reply})
}

func convertReviewObject(raw []byte, kind string, versions []string, desired string, convert ConvertObject) ([]byte, error) {
	var fields map[string]json.RawMessage
	var meta struct {
		Name      string    `json:"name"`
		Namespace string    `json:"namespace"`
		UID       types.UID `json:"uid"`
	}
	var source, actual string
	if !decodeReview(raw, &fields) || !decodeReview(fields["apiVersion"], &source) || !slices.Contains(versions, source) ||
		!decodeReview(fields["kind"], &actual) || actual != kind || !decodeReview(fields["metadata"], &meta) || meta.Name == "" {
		return nil, fmt.Errorf("unsupported or malformed object")
	}
	metadata, objectKind := bytes.Clone(fields["metadata"]), bytes.Clone(fields["kind"])
	if err := convert(fields, source, desired); err != nil {
		return nil, err
	}
	if !bytes.Equal(fields["metadata"], metadata) || !bytes.Equal(fields["kind"], objectKind) {
		return nil, fmt.Errorf("conversion changed object identity")
	}
	if source == desired {
		return raw, nil
	}
	fields["apiVersion"], _ = json.Marshal(desired)
	return json.Marshal(fields)
}

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"unicode/utf8"

	admission "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const greetingHub = "lab.example/v1"

func greetingField(version string) string {
	switch version {
	case greetingHub:
		return "message"
	case "lab.example/v1beta1":
		return "text"
	case "lab.example/v1alpha1":
		return "greeting"
	}
	return ""
}

func greetingScheme() (*Scheme, error) {
	s := new(Scheme)
	for _, version := range []string{greetingHub, "lab.example/v1beta1", "lab.example/v1alpha1"} {
		t := SchemeType{APIVersion: version, Kind: "Greeting", Namespaced: true}
		valid := func(raw []byte) bool {
			var obj struct {
				Spec map[string]json.RawMessage `json:"spec"`
			}
			var value *string
			return decodeReview(raw, &obj) && decodeReview(obj.Spec[greetingField(version)], &value) && value != nil
		}
		if version == greetingHub {
			if err := s.RegisterHub(t, valid); err != nil {
				return nil, err
			}
		} else if err := s.RegisterSpoke(t, valid, convertGreeting, convertGreeting); err != nil {
			return nil, err
		}
	}
	if err := s.SetDefault(greetingHub, "Greeting", defaultGreeting); err != nil {
		return nil, err
	}
	return s, nil
}

func defaultGreeting(fields map[string]json.RawMessage, _, _ string) error {
	var spec map[string]json.RawMessage
	if raw, ok := fields["spec"]; ok && !decodeReview(raw, &spec) {
		return fmt.Errorf("invalid spec")
	}
	if spec == nil {
		spec = map[string]json.RawMessage{}
	}
	if val, ok := spec["message"]; !ok || string(val) == "null" {
		spec["message"] = json.RawMessage(`"Hello"`)
	}
	out, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	fields["spec"] = out
	return nil
}

func greetingWebhookPaths() []string {
	return []string{"/mutate-greetings", "/validate-greetings", "/convert-greetings", "/audit-greetings"}
}

func reviewWebhook(path string, body []byte) (int, []byte) {
	return reviewHTTPWebhook(context.Background(), WebhookRequest{Path: path}, body)
}

func reviewHTTPWebhook(_ context.Context, request WebhookRequest, body []byte) (int, []byte) {
	path := request.Path
	switch path {
	case "/validate-greetings", "/mutate-greetings", "/audit-greetings":
		kind := metav1.GroupVersionKind{Group: "lab.example", Version: "v1", Kind: "Greeting"}
		return request.AdmissionWebhook(body, kind, "greetings", func(r *admission.AdmissionRequest) admission.AdmissionResponse {
			if path == "/audit-greetings" {
				return auditGreeting(r, request)
			}
			return admitGreeting(r, path == "/mutate-greetings")
		})
	case "/convert-greetings":
		scheme, err := greetingScheme()
		if err != nil {
			return http.StatusInternalServerError, nil
		}
		return scheme.ConversionWebhook(body, greetingHub, "Greeting")
	default:
		return http.StatusNotFound, nil
	}
}

func admitGreeting(r *admission.AdmissionRequest, mutate bool) admission.AdmissionResponse {
	allow := admission.AdmissionResponse{Allowed: true}
	if r.Operation == admission.Delete {
		return allow
	}
	deny := admission.AdmissionResponse{Result: &metav1.Status{
		Status: metav1.StatusFailure, Code: 422, Reason: metav1.StatusReasonInvalid,
		Message: "spec.message must be a nonblank string of at most 80 characters",
	}}
	var obj struct {
		Spec *struct {
			Message *string `json:"message"`
		} `json:"spec"`
	}
	if !decodeReview(r.Object.Raw, &obj) {
		return deny
	}
	if obj.Spec == nil || obj.Spec.Message == nil {
		if !mutate {
			return deny
		}
		scheme, err := greetingScheme()
		if err != nil {
			return deny
		}
		defaulted, err := scheme.DefaultObject(r.Object.Raw)
		var data struct {
			Spec map[string]json.RawMessage `json:"spec"`
		}
		if err != nil || !decodeReview(defaulted, &data) {
			return deny
		}
		if obj.Spec == nil {
			replacement, _ := json.Marshal(data.Spec)
			allow.Patch = fmt.Appendf(nil, `[{"op":"add","path":"/spec","value":%s}]`, replacement)
		} else {
			allow.Patch = fmt.Appendf(nil, `[{"op":"add","path":"/spec/message","value":%s}]`, data.Spec["message"])
		}
		allow.Warnings = []string{"defaulted spec.message to Hello"}
	} else if !mutate && (strings.Trim(*obj.Spec.Message, " \t\r\n\f") == "" || utf8.RuneCountInString(*obj.Spec.Message) > 80) {
		return deny
	}
	return allow
}

func convertGreeting(fields map[string]json.RawMessage, source, target string) error {
	from, to := greetingField(source), greetingField(target)
	if from == "" || to == "" || (source != greetingHub && target != greetingHub) {
		return fmt.Errorf("unknown conversion leg")
	}
	var spec map[string]json.RawMessage
	var value *string
	if !decodeReview(fields["spec"], &spec) || !decodeReview(spec[from], &value) || value == nil {
		return fmt.Errorf("expected a string at spec.%s", from)
	}
	if source == target {
		return nil
	}
	if _, exists := spec[to]; exists {
		return fmt.Errorf("field collision at spec.%s", to)
	}
	spec[to] = spec[from]
	delete(spec, from)
	raw, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	fields["spec"] = raw
	return nil
}

package main

import (
	"slices"

	admission "k8s.io/api/admission/v1"
	responses "sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

// Audit a bounded classification only. Never copy a username, group,
// request header, options or an object into the public response.
func auditGreeting(r *admission.AdmissionRequest, httpReq WebhookRequest) admission.AdmissionResponse {
	check := admitGreeting(r, false)
	result := responses.Allowed("")
	if !check.Allowed {
		result = responses.Denied(check.Result.Message)
	}
	tags := map[string]string{
		"operation": string(r.Operation),
		"scope":     "cluster", "target": "generated", "dry-run": "unset",
		"subject": "unknown", "source": "original", "subresource": "root",
		"old-object": "absent", "options": "absent", "audit-id": "absent",
	}
	if r.Namespace != "" {
		tags["scope"] = "namespaced"
	}
	if r.Name != "" {
		tags["target"] = "named"
	}
	if r.DryRun != nil {
		tags["dry-run"] = "false"
		if *r.DryRun {
			tags["dry-run"] = "true"
			result = result.WithWarnings("dry-run: no changes will be persisted")
		}
	}
	switch {
	case slices.Contains(r.UserInfo.Groups, "system:serviceaccounts"):
		tags["subject"] = "service-account"
	case slices.Contains(r.UserInfo.Groups, "system:unauthenticated"):
		tags["subject"] = "anonymous"
	case slices.Contains(r.UserInfo.Groups, "system:authenticated"):
		tags["subject"] = "authenticated"
	}
	if (r.RequestKind != nil && *r.RequestKind != r.Kind) ||
		(r.RequestResource != nil && *r.RequestResource != r.Resource) ||
		(r.RequestSubResource != "" && r.RequestSubResource != r.SubResource) {
		tags["source"] = "converted"
	}
	if r.SubResource == "status" {
		tags["subresource"] = "status"
	} else if r.SubResource != "" {
		tags["subresource"] = "other"
	}
	if len(r.OldObject.Raw) > 0 {
		tags["old-object"] = "present"
	}
	if len(r.Options.Raw) > 0 {
		tags["options"] = "present"
	}
	if httpReq.Header("Audit-ID") != "" {
		tags["audit-id"] = "present"
	}
	result.AuditAnnotations = tags
	return result.AdmissionResponse
}

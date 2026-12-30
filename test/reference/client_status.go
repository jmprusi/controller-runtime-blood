package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"
	"unicode/utf8"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kjson "sigs.k8s.io/json"
)

// Preserve the existing HTTP fallback for plain errors. Only a strictly
// decoded Status can supply server text to the JSON diagnostic.
func decodeAPIStatus(raw []byte) (metav1.Status, bool) {
	var status metav1.Status
	duplicates, err := kjson.UnmarshalStrict(raw, &status, kjson.DisallowDuplicateFields)
	valid := err == nil && len(duplicates) == 0 && utf8.Valid(raw) && status.Kind == "Status" &&
		(status.APIVersion == "" || status.APIVersion == "v1") &&
		(status.Status == "" || status.Status == metav1.StatusFailure) && status.Code >= 0 &&
		(status.Details == nil || status.Details.RetryAfterSeconds >= 0)
	if !valid {
		status.Details = nil
	}
	return status, valid
}

// The generic HTTP client performs no inline retry. Include both server hints
// in the queue's floor, without changing the original Status details.
func recordResponseError(resp *http.Response, failure *APIError) {
	failure.HTTPCode = resp.StatusCode
	if failure.Code == 0 {
		failure.Code = int32(resp.StatusCode)
	}
	if seconds, err := strconv.ParseUint(resp.Header.Get("Retry-After"), 10, 32); err == nil {
		failure.RetryAfter = max(failure.RetryAfter, time.Duration(seconds)*time.Second)
	}
}

func clientStatusDiagnostic(err error) error {
	var failure *APIError
	if !errors.As(err, &failure) {
		return err
	}
	// Project only recognized failure fields. List metadata, response headers
	// and undecoded input do not belong in a command-line error.
	status := struct {
		APIVersion string                `json:"apiVersion"`
		Kind       string                `json:"kind"`
		Status     string                `json:"status"`
		Code       int32                 `json:"code"`
		Reason     metav1.StatusReason   `json:"reason,omitempty"`
		Message    string                `json:"message,omitempty"`
		Details    *metav1.StatusDetails `json:"details,omitempty"`
	}{APIVersion: "v1", Kind: "Status", Status: metav1.StatusFailure, Code: int32(failure.HTTPCode), Message: "API request failed"}
	if failure.structured {
		status.Code, status.Reason, status.Message, status.Details = failure.Code, failure.Reason, failure.Message, failure.Details
	}
	data, encodeErr := json.Marshal(status)
	if encodeErr != nil {
		return errors.New("API request failed")
	}
	return errors.New(string(data))
}

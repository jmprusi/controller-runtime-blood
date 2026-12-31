package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metavalidation "k8s.io/apimachinery/pkg/apis/meta/internalversion/validation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Keep request bodies opaque. Reading only the identity also preserves unknown
// fields and precise numbers in custom resources and merge patches.
type operation struct {
	transforms                                        *clientTransforms
	interceptRequest, interceptResponse, redactStream bool
	apiQPS, apiBurst, apiMaxRetries, apiWatchRetries  int
	identityFiles                                     clientFiles
	reloadClientCertificate                           bool
	clientCertificateRefresh                          time.Duration
	http2                                             bool
	logs                                              *PodLogOptions
	owner                                             *ownerCommand
	group                                             string // Only used by the standalone resolver.
	statusJSON, withStatus                            bool
	kubeconfig                                        Kubeconfig
	caFile, tokenFile                                 string
	verb, version, kind, namespace, name              string
	status, force, dryRun, allPages, metadataOnly     bool
	subresource                                       string
	labelSelector, fieldSelector, resourceVersion     string
	resourceVersionMatch                              metav1.ResourceVersionMatch
	timeoutSeconds                                    int64
	allowWatchBookmarks, sendInitialEvents            bool
	limit, continuation, fieldManager                 string
	patchType, fieldValidation, listKind              string
	deleteOptions                                     *metav1.DeleteOptions
}

// Object names, unlike namespaces and discovery resource names, can include
// colons (e.g. RBAC's system:controller:job-controller). Keep one literal URL
// segment and leave kind-specific naming rules to the API server.
var objectSegment = regexp.MustCompile(`^[A-Za-z0-9._:-]+$`)

func validObjectName(name string) bool {
	return name != "." && name != ".." && objectSegment.MatchString(name)
}

func (op operation) hasBody() bool {
	return op.verb == "create" || op.verb == "update" || op.verb == "patch" || op.verb == "apply"
}

func (op operation) deletes() bool { return op.verb == "delete" || op.verb == "delete-collection" }

func (op operation) validateBody(body []byte) error {
	if op.verb == "patch" && op.patchType == "json" {
		return validateJSONPatch(body)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil || obj == nil {
		return fmt.Errorf("expected a JSON object")
	}
	var meta map[string]json.RawMessage
	if data, ok := obj["metadata"]; ok {
		if err := json.Unmarshal(data, &meta); err != nil || meta == nil {
			return fmt.Errorf("expected metadata object")
		}
	}
	matches := func(raw json.RawMessage, expected string) bool {
		if raw == nil {
			return true
		}
		var value *string
		return json.Unmarshal(raw, &value) == nil && value != nil && *value == expected
	}
	if !matches(obj["apiVersion"], op.version) || !matches(obj["kind"], op.kind) ||
		!matches(meta["namespace"], op.namespace) || (op.name != "" && !matches(meta["name"], op.name)) {
		return fmt.Errorf("object identity does not match request")
	}
	if op.verb == "create" && meta["name"] != nil {
		var name string
		if json.Unmarshal(meta["name"], &name) != nil || !validObjectName(name) {
			return fmt.Errorf("invalid metadata.name")
		}
	}
	return nil
}

func (op operation) matchPolicy() metav1.ResourceVersionMatch {
	if op.sendInitialEvents && op.resourceVersionMatch == "" {
		return metav1.ResourceVersionMatchNotOlderThan
	}
	return op.resourceVersionMatch
}

func (op operation) validateCollectionOptions() error {
	watch := op.verb == "watch"
	if !watch && (op.allowWatchBookmarks || op.sendInitialEvents) {
		return fmt.Errorf("watch options require watch")
	}
	if !watch && op.verb != "list" && (op.resourceVersionMatch != "" || op.timeoutSeconds != 0) {
		return fmt.Errorf("collection options require list or watch")
	}
	if op.timeoutSeconds < 0 || op.timeoutSeconds > 2147483647 {
		return fmt.Errorf("invalid timeout seconds")
	}
	if op.resourceVersionMatch == "" && !op.sendInitialEvents {
		return nil
	}
	opts := internalversion.ListOptions{
		Watch: watch, ResourceVersion: op.resourceVersion,
		ResourceVersionMatch: op.matchPolicy(), Continue: op.continuation,
	}
	if op.sendInitialEvents {
		opts.SendInitialEvents = &op.sendInitialEvents
	}
	return metavalidation.ValidateListOptions(&opts, true).ToAggregate()
}

func (op operation) query() string {
	q := url.Values{}
	for key, value := range map[string]string{
		"labelSelector": op.labelSelector, "fieldSelector": op.fieldSelector,
		"resourceVersion": op.resourceVersion, "resourceVersionMatch": string(op.matchPolicy()), "limit": op.limit,
		"continue": op.continuation, "fieldManager": op.fieldManager,
		"fieldValidation": op.fieldValidation,
	} {
		if value != "" {
			q.Set(key, value)
		}
	}
	if op.force {
		q.Set("force", "true")
	}
	if op.dryRun && op.hasBody() {
		q.Set("dryRun", "All")
	}
	if op.timeoutSeconds > 0 {
		q.Set("timeoutSeconds", strconv.FormatInt(op.timeoutSeconds, 10))
	}
	if op.verb == "watch" {
		q.Set("watch", "true")
		if op.allowWatchBookmarks || op.sendInitialEvents {
			q.Set("allowWatchBookmarks", "true")
		}
		if op.sendInitialEvents {
			q.Set("sendInitialEvents", "true")
		}
	}
	return q.Encode()
}

func discoveryPath(version string) string {
	if version == "v1" {
		return "/api/v1"
	}
	return "/apis/" + version
}

type discoveryError struct{ error }

func (e *discoveryError) Unwrap() error { return e.error }

func (c *apiClient) discover(ctx context.Context, version string) (*metav1.APIResourceList, error) {
	slot := c.discovered.slot(version)
	if slot != nil {
		if cached := slot.Load(); cached != nil {
			return cached, nil
		}
		select {
		case slot.refreshing <- struct{}{}:
			defer func() { <-slot.refreshing }()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if cached := slot.Load(); cached != nil {
			return cached, nil
		}
	}
	list, err := c.fetchDiscovery(ctx, version)
	if err != nil {
		return nil, err
	}
	if slot != nil {
		slot.CompareAndSwap(nil, list)
		return slot.Load(), nil
	}
	return list, nil
}

func (c *apiClient) fetchDiscovery(ctx context.Context, version string) (*metav1.APIResourceList, error) {
	body, err := c.call(ctx, http.MethodGet, discoveryPath(version), "", nil, nil)
	if err != nil {
		return nil, &discoveryError{err}
	}
	return decodeResourceList(version, body)
}

// Resolve the exact root kind before constructing a path. A status entry often
// has the same kind as its parent and must never win the root lookup.
func (c *apiClient) resolve(ctx context.Context, op operation) (string, error) {
	target, _, err := c.resolveTarget(ctx, op)
	return target.path, err
}

func resourcePath(list *metav1.APIResourceList, op operation) (string, error) {
	target, err := resolveResource(list, op)
	return target.path, err
}

func (c *apiClient) execute(ctx context.Context, op operation, body []byte, out io.Writer) error {
	return c.executeTracked(ctx, op, body, out, nil)
}

func (c *apiClient) executeTracked(ctx context.Context, op operation, body []byte, out io.Writer, reader *CacheReader) error {
	if err := op.validateCollectionOptions(); err != nil {
		return err
	}
	if err := op.validateNameAndSubresource(); err != nil {
		return err
	}
	if err := op.validateWriteOptions(); err != nil {
		return err
	}
	if op.metadataOnly {
		if err := op.validateMetadata(); err != nil {
			return err
		}
		if len(body) != 0 {
			return fmt.Errorf("unexpected metadata request body")
		}
		return metadataError(c.executeMetadata(ctx, op, out))
	}
	typed := op.subresource != "" && op.subresource != "status"
	if !op.hasBody() && len(body) != 0 {
		return fmt.Errorf("unexpected request body")
	}
	if op.hasBody() && !typed {
		if err := op.validateBody(body); err != nil {
			if op.transforms != nil {
				return errTransformation
			}
			return err
		}
	}
	if op.allPages {
		result, err := c.readList(ctx, op, true)
		if err != nil {
			return err
		}
		return result.write(out)
	}
	target, discovery, err := c.resolveTarget(ctx, op)
	if err != nil {
		return err
	}
	if op.hasBody() && typed {
		// Subresource bodies can use a GVK from a different API group.
		bodyOp := op
		bodyOp.kind, bodyOp.version = target.kind, target.version
		if err := bodyOp.validateBody(body); err != nil {
			if op.transforms != nil {
				return errTransformation
			}
			return err
		}
	}
	if op.transforms != nil && op.transforms.request != nil {
		body, err = op.transformBody(target, body)
		if err != nil {
			return err
		}
	}
	path := target.path
	if query := op.query(); query != "" {
		path += "?" + query
	}
	method, media := http.MethodGet, ""
	switch op.verb {
	case "create":
		method, media = http.MethodPost, "application/json"
	case "update":
		method, media = http.MethodPut, "application/json"
	case "patch":
		method, media = http.MethodPatch, "application/merge-patch+json"
		if op.patchType == "json" {
			media = "application/json-patch+json"
		} else if op.patchType == "strategic" {
			media = "application/strategic-merge-patch+json"
		}
	case "apply":
		method, media = http.MethodPatch, "application/apply-patch+yaml"
	case "delete", "delete-collection":
		method = http.MethodDelete
		if op.deleteOptions != nil || op.dryRun || op.verb == "delete-collection" {
			options := metav1.DeleteOptions{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "DeleteOptions"}}
			if op.deleteOptions != nil {
				options = *op.deleteOptions
			}
			if op.dryRun {
				options.DryRun = []string{"All"}
			}
			media = "application/json"
			body, err = json.Marshal(options)
			if err != nil {
				return err
			}
		}
	case "watch":
		_, err := c.call(ctx, method, path, "", nil, func(in io.Reader) error {
			return checkedWatchJSON(in, op.redactStream, func(action string, object, raw json.RawMessage) error {
				if op.redactStream {
					next, err := redactFrame(collectionScope(discovery, op), action, object, raw)
					if err != nil {
						return err
					}
					raw = next
				}
				return writeJSON(out, raw)
			})
		})
		return err
	}
	// Only discovery can tell us whether this subresource represents the
	// parent. Reserve against that same resolved target, with no second lookup.
	var sub *subresourceWrite
	if typed && reader != nil {
		sub, err = reader.beginSubresource(ctx, op, target, body)
		if err != nil {
			return err
		}
	}
	var observed *transformedReply
	if op.transforms != nil && op.transforms.response != nil {
		observed = &transformedReply{}
	}
	reply, err := c.callObserved(ctx, method, path, media, "application/json", body, nil, apiBodyLimit, observed)
	if sub != nil {
		if ack := sub.finish(reply, err); ack != nil && err == nil {
			return ack
		} else {
			err = ack
		}
	}
	if observed != nil && observed.wire != 0 {
		reply, err = op.transformReply(target, *observed, err)
	}
	if err != nil {
		return err
	}
	if len(reply) == 0 {
		return nil
	} // HTTP 204
	return writeJSON(out, reply)
}

const apiBodyLimit = 128 << 20

func readBody(r io.Reader) ([]byte, error) { return readBoundedBody(r, apiBodyLimit) }

func readBoundedBody(r io.Reader, limit int) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, int64(limit)+1))
	if len(data) > limit {
		return nil, fmt.Errorf("oversized API body")
	}
	return data, err
}

func (c *apiClient) call(ctx context.Context, method, path, media string, body []byte, stream func(io.Reader) error) ([]byte, error) {
	return c.callWithAccept(ctx, method, path, media, "application/json", body, stream)
}

func (c *apiClient) callWithAccept(ctx context.Context, method, path, media, accept string, body []byte, stream func(io.Reader) error) ([]byte, error) {
	return c.callBounded(ctx, method, path, media, accept, body, stream, apiBodyLimit)
}

func (c *apiClient) callBounded(ctx context.Context, method, path, media, accept string, body []byte, stream func(io.Reader) error, limit int) (_ []byte, err error) {
	return c.callObserved(ctx, method, path, media, accept, body, stream, limit, nil)
}

func (c *apiClient) callObserved(ctx context.Context, method, path, media, accept string, body []byte, stream func(io.Reader) error, limit int, observed *transformedReply) (_ []byte, err error) {
	if accept == metadataAccept || accept == metadataListAccept {
		defer func() { err = metadataError(err) }()
	}
	// client-go records sizes and latency only for ordinary requests.
	// Watch and log streams still count at headers in requests_total.
	var start time.Time
	observe := stream == nil && c.rest != nil && c.rest.options != (RESTMetricOptions{})
	if observe && c.rest.options.Duration {
		start = time.Now()
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if c.http2 && method != http.MethodGet {
		// Leave retries to the reconciler. net/http may otherwise replay a
		// mutation on GOAWAY or REFUSED_STREAM. It treats http.NoBody as
		// replayable too, so use a single-use empty reader for plain DELETE.
		req.GetBody = nil
		if req.Body == http.NoBody {
			req.Body = io.NopCloser(bytes.NewReader(nil))
		}
	}
	req.Header.Set("Accept", accept)
	if media != "" {
		req.Header.Set("Content-Type", media)
	}
	resp, cancel, err := c.sendAPI(req, stream != nil, len(body))
	if cancel != nil {
		defer cancel()
	}
	if err != nil {
		if observe {
			c.rest.finish(req, start, -1)
		}
		return nil, err
	}
	defer resp.Body.Close()
	ok := resp.StatusCode >= 200 && resp.StatusCode < 300
	if ok && stream != nil {
		c.warnings.observe(resp)
		return nil, stream(watchResponse{Reader: resp.Body, response: resp})
	}
	data, err := readBoundedBody(resp.Body, limit)
	if observe {
		size := -1
		if err == nil && (ok || len(data) > 0) {
			size = len(data)
		}
		c.rest.finish(req, start, size)
	}
	if err != nil {
		return nil, err
	}
	c.warnings.observe(resp)
	if observed != nil && resp.StatusCode != http.StatusNoContent {
		observed.wire, observed.code, observed.body = resp.StatusCode, resp.StatusCode, data
	}
	if resp.StatusCode == http.StatusNoContent {
		return nil, nil
	}
	// A custom resource may have an arbitrary status field. Only decode it
	// as metav1.Status after the envelope identifies the object.
	var envelope struct{ Kind string }
	if ok && (json.Unmarshal(data, &envelope) != nil || len(bytes.TrimSpace(data)) == 0 || bytes.TrimSpace(data)[0] != '{') {
		return nil, fmt.Errorf("invalid API response object")
	}
	if !ok || envelope.Kind == "Status" {
		status, structured := decodeAPIStatus(data)
		if ok && status.Status != metav1.StatusFailure && json.Unmarshal(data, &metav1.Status{}) != nil {
			return nil, fmt.Errorf("invalid API status")
		}
		if !ok || status.Status == metav1.StatusFailure {
			failure := statusError(resp.StatusCode, status)
			failure.structured = structured
			if resp.StatusCode == http.StatusNotFound {
				failure.inconsistent404 = !validMissingResponse(data)
			}
			recordResponseError(resp, failure)
			if observed != nil {
				observed.code = int(failure.Code)
				observed.retryAfter = failure.RetryAfter
			}
			return nil, failure
		}
	}
	return data, nil
}

// APIError carries the Kubernetes Status fields without requiring a caller
// to interpret diagnostics. Plain HTTP errors have a code and no API reason.
type APIError struct {
	HTTPCode   int // The wire response code, even for an embedded Status failure.
	Code       int32
	Reason     metav1.StatusReason
	Message    string
	Details    *metav1.StatusDetails
	RetryAfter time.Duration // Greater of Retry-After and details.retryAfterSeconds.

	structured      bool
	watchEvent      bool
	inconsistent404 bool // malformed or contradictory structured absence response
}

// Status lets apimachinery's IsNotFound, IsConflict and IsGone inspect this error.
func (e *APIError) Status() metav1.Status {
	return metav1.Status{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"},
		Status: metav1.StatusFailure, Code: e.Code, Reason: e.Reason, Message: e.Message, Details: e.Details.DeepCopy()}
}

func (e *APIError) Error() string {
	reason := string(e.Reason)
	if reason == "" {
		reason = http.StatusText(int(e.Code))
	}
	return fmt.Sprintf("API error %d %s: %s", e.Code, reason, e.Message)
}

func statusError(httpCode int, status metav1.Status) *APIError {
	if status.Code == 0 {
		status.Code = int32(httpCode)
	}
	e := &APIError{Code: status.Code, Reason: status.Reason, Message: status.Message, HTTPCode: httpCode, Details: status.Details}
	if status.Details != nil {
		e.RetryAfter = time.Duration(max(0, status.Details.RetryAfterSeconds)) * time.Second
	}
	return e
}

func writeJSON(out io.Writer, data []byte) error {
	var line bytes.Buffer
	if err := json.Compact(&line, data); err != nil {
		return err
	}
	line.WriteByte('\n')
	_, err := line.WriteTo(out)
	return err
}

// Keep response hints available at the point where a watch ERROR is decoded.
// Read and callback errors can be shared cancellation causes from another request.
type watchResponse struct {
	io.Reader
	response *http.Response
}

func watchJSON(in io.Reader, emit func(string, json.RawMessage, json.RawMessage) error) error {
	return checkedWatchJSON(in, false, emit)
}

func checkedWatchJSON(in io.Reader, strict bool, emit func(string, json.RawMessage, json.RawMessage) error) error {
	dec := json.NewDecoder(in)
	for {
		var raw json.RawMessage
		if err := dec.Decode(&raw); err == io.EOF {
			return nil
		} else if err != nil {
			return err
		}
		if strict {
			frame, err := transformDocument(raw)
			fields, ok := frame.(map[string]any)
			if err != nil || !ok || !unambiguousTransformKeys(fields, "type", "object") {
				return errTransformation
			}
		}
		var event struct {
			Type   string
			Object json.RawMessage
		}
		if err := json.Unmarshal(raw, &event); err != nil || len(event.Object) == 0 || event.Object[0] != '{' {
			return fmt.Errorf("invalid watch event")
		}
		switch event.Type {
		case "ADDED", "MODIFIED", "DELETED", "BOOKMARK":
			if err := emit(event.Type, event.Object, raw); err != nil {
				return err
			}
		case "ERROR":
			status, valid := decodeAPIStatus(event.Object)
			if !valid || status.APIVersion != "v1" {
				return fmt.Errorf("invalid watch status")
			}
			err := statusError(0, status)
			err.watchEvent, err.structured = true, true
			if wire, ok := in.(watchResponse); ok {
				recordResponseError(wire.response, err)
			}
			return err
		default:
			return fmt.Errorf("unknown watch event %q", event.Type)
		}
	}
}

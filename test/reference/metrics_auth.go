package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	tokenReviewVersion  = "authentication.k8s.io/v1"
	accessReviewVersion = "authorization.k8s.io/v1"
	metricsReviewLimit  = 256 << 10
)

// Keep review traffic separate from informers, discovery and the election
// client. The scraper's credential belongs only in the TokenReview body.
type metricsReviewer struct {
	api   *apiClient
	slots chan struct{}
}

func newMetricsReviewer(cfg connectionConfig) (*metricsReviewer, error) {
	if strings.HasPrefix(cfg.endpoint, "https://") && (cfg.tokenFile != "" || cfg.token != "" || cfg.identity != nil) {
		if api, err := newConfiguredClient(cfg); err == nil {
			return &metricsReviewer{api, make(chan struct{}, 4)}, nil
		}
	}
	return nil, fmt.Errorf("metrics authorization requires an authenticated HTTPS API client")
}

// RFC 6750 b64token, with one unambiguous header. Never include a bad
// header, decoded user or upstream reason in a diagnostic.
func scrapeToken(headers []string) string {
	if len(headers) != 1 {
		return ""
	}
	scheme, tail, ok := strings.Cut(headers[0], " ")
	if !ok || len(scheme) != 6 || !strings.EqualFold(scheme, "Bearer") {
		return ""
	}
	token := strings.Trim(tail, " ")
	if len(token) == 0 || len(token) > 8192 {
		return ""
	}
	start := strings.TrimRight(token, "=")
	if start == "" {
		return ""
	}
	for i := 0; i < len(start); i++ {
		b := start[i]
		if !(b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || strings.ContainsRune("-._~+/", rune(b))) {
			return ""
		}
	}
	return token
}

func (m *metricsReviewer) authorize(r *http.Request, path string) int {
	token := scrapeToken(r.Header.Values("Authorization"))
	if token == "" {
		return http.StatusUnauthorized
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	select {
	case m.slots <- struct{}{}:
		defer func() { <-m.slots }()
	case <-ctx.Done():
		return http.StatusInternalServerError
	}
	status := m.review(ctx, tokenReviewVersion, "TokenReview", "tokenreviews", map[string]any{"token": token})
	spec, code := metricsSubject(status, path)
	if code != http.StatusOK {
		return code
	}
	status = m.review(ctx, accessReviewVersion, "SubjectAccessReview", "subjectaccessreviews", spec)
	return metricsDecision(status)
}

// POST only the fixed Kubernetes v1 review envelopes. Reading only successful
// bounded JSON replies also avoids ever rendering an API error containing a token.
func (m *metricsReviewer) review(ctx context.Context, version, kind, plural string, spec map[string]any) map[string]any {
	body, err := json.Marshal(map[string]any{"kind": kind, "apiVersion": version, "spec": spec})
	if err != nil || len(body) > metricsReviewLimit {
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, m.api.base+"/apis/"+version+"/"+plural, bytes.NewReader(body))
	if err != nil {
		return nil
	}
	req.GetBody = nil
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	resp, err := m.api.http.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	media, _, _ := strings.Cut(resp.Header.Get("Content-Type"), ";")
	if (resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated) || !strings.EqualFold(strings.TrimSpace(media), "application/json") {
		return nil
	}
	payload, err := io.ReadAll(io.LimitReader(resp.Body, metricsReviewLimit+1))
	if err != nil || len(payload) > metricsReviewLimit || ctx.Err() != nil {
		return nil
	}
	doc, err := childJSON(payload)
	if err != nil || doc["apiVersion"] != version || doc["kind"] != kind {
		return nil
	}
	status, _ := doc["status"].(map[string]any)
	return status
}

func reviewStrings(value any) bool {
	items, ok := value.([]any)
	if !ok {
		return false
	}
	for _, v := range items {
		if _, ok := v.(string); !ok {
			return false
		}
	}
	return true
}

// Copy only fields allowed by SubjectAccessReviewSpec. In particular,
// request-scoped attributes never come from the client or TokenReview.
func metricsSubject(status map[string]any, path string) (map[string]any, int) {
	if status == nil {
		return nil, 500
	}
	if msg, ok := status["error"]; ok && msg != "" {
		return nil, 500
	}
	if audiences, ok := status["audiences"]; ok && !reviewStrings(audiences) {
		return nil, 500
	}
	// The API omits authenticated=false from an unsuccessful review.
	if auth, ok := status["authenticated"]; !ok || auth == false {
		return nil, 401
	} else if auth != true {
		return nil, 500
	}
	user, _ := status["user"].(map[string]any)
	name, ok := user["username"].(string)
	if !ok || name == "" {
		return nil, 500
	}
	spec := map[string]any{
		"user":                  name,
		"nonResourceAttributes": map[string]string{"verb": "get", "path": path},
	}
	if raw, present := user["uid"]; present {
		uid, ok := raw.(string)
		if !ok {
			return nil, 500
		}
		if uid != "" {
			spec["uid"] = uid
		}
	}
	if groups, present := user["groups"]; present {
		if !reviewStrings(groups) {
			return nil, 500
		}
		if len(groups.([]any)) != 0 {
			spec["groups"] = groups
		}
	}
	if raw, present := user["extra"]; present {
		extra, ok := raw.(map[string]any)
		if !ok {
			return nil, 500
		}
		for _, values := range extra {
			if !reviewStrings(values) {
				return nil, 500
			}
		}
		if len(extra) != 0 {
			spec["extra"] = extra
		}
	}
	return spec, 200
}

func metricsDecision(status map[string]any) int {
	if msg, ok := status["evaluationError"]; ok && msg != "" {
		return 500
	}
	if reason, exists := status["reason"]; exists {
		if _, ok := reason.(string); !ok {
			return 500
		}
	}
	allowed, ok := status["allowed"].(bool)
	if !ok {
		return 500
	}
	if denied, present := status["denied"]; present && denied != false && (denied != true || allowed) {
		return 500
	}
	if !allowed {
		return 403
	}
	return 200
}

package main

import (
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"
)

type WebhookMedia uint8

const (
	WebhookJSON WebhookMedia = iota
	WebhookText
)

type WebhookField struct{ Key, Value string }

// WebhookResponse is an application result. The server owns HTTP framing
// and validates the whole result before writing the final response.
type WebhookResponse struct {
	Code    int
	Body    []byte
	Media   WebhookMedia
	Headers []WebhookField
}

// Respond lets HTTP handlers opt into typed output while retaining the
// existing handler signature for ordinary JSON admission reviews.
func (r WebhookRequest) Respond(reply WebhookResponse) (int, []byte) {
	if r.response != nil {
		*r.response = reply
	}
	return reply.Code, reply.Body
}

const webhookPlain = "text/plain; charset=utf-8"

func (r WebhookResponse) prepare(media string) (int, http.Header, []byte) {
	if fields, ok := r.validatedHeaders(media); ok {
		return r.Code, fields, r.Body
	}
	return http.StatusInternalServerError, http.Header{"Content-Type": {webhookPlain}}, nil
}

func (r WebhookResponse) validatedHeaders(media string) (http.Header, bool) {
	switch r.Code {
	case 200, 201, 202:
	case 204:
		if len(r.Body) != 0 {
			return nil, false
		}
	default:
		if r.Code < 400 || r.Code > 599 {
			return nil, false
		}
	}
	// Preserve the existing review/conversion response policy. A converted
	// document can be larger than its bounded input.
	custom := r.Code != 200 || r.Media != WebhookJSON || len(r.Headers) != 0
	if (custom && len(r.Body) > webhookBodyLimit) || !utf8.Valid(r.Body) || len(r.Headers) > 16 {
		return nil, false
	}
	switch r.Media {
	case WebhookJSON:
	case WebhookText:
		media = webhookPlain
	default:
		return nil, false
	}
	headers := make(http.Header, len(r.Headers)+1)
	if r.Code != 204 {
		headers.Set("Content-Type", media)
	}
	size := 0
	for _, h := range r.Headers {
		if len(h.Key) > 64 || len(h.Value) == 0 || len(h.Value) > 512 {
			return nil, false
		}
		size += len(h.Key) + len(h.Value) + 4
		if size > 4096 || !validWebhookField(h.Key, h.Value) || headers.Get(h.Key) != "" {
			return nil, false
		}
		headers.Set(h.Key, h.Value)
	}
	return headers, true
}

func validWebhookField(key, value string) bool {
	if strings.TrimSpace(value) != value {
		return false
	}
	for i := 0; i < len(value); i++ {
		if value[i] < 32 || value[i] > 126 {
			return false
		}
	}
	for _, c := range key {
		if c != '-' && !(c >= 'A' && c <= 'Z') && !(c >= 'a' && c <= 'z') && !(c >= '0' && c <= '9') {
			return false
		}
	}
	key = strings.ToLower(key)
	switch key {
	case "retry-after":
		n, err := strconv.ParseUint(value, 10, 32)
		return err == nil && n <= 86400 && strconv.FormatUint(n, 10) == value
	case "cache-control", "x-result", "x-worker", "x-request-id", "x-correlation-id":
		return true
	case "etag":
		value = strings.TrimPrefix(value, "W/")
		return len(value) >= 2 && value[0] == '"' && value[len(value)-1] == '"' && !strings.ContainsAny(value[1:len(value)-1], " \"")
	}
	// A dedicated prefix keeps unrelated proxy and browser policy
	// fields out of application responses.
	return strings.HasPrefix(key, "x-app-") && !strings.HasSuffix(key, "-") && !strings.Contains(key, "--")
}

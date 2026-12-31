package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"unicode/utf8"
)

// Keep application routes out of the transport. Each registration binds
// a trusted dispatch name. The incoming path never becomes a metric label.
func enableGreetingTools(s *WebhookServer) error {
	return enableGreetingRoutes(s, true, false, false)
}

func enableGreetingRoutes(s *WebhookServer, tools, files, responses bool) error {
	for _, path := range greetingWebhookPaths() {
		if err := s.Mux.Register("POST", path, "review"); err != nil {
			return err
		}
	}
	s.Started = new(WebhookStarted)
	if responses {
		if err := s.Mux.Register("GET", "/webhook/responses/{kind}", "response"); err != nil {
			return err
		}
	}
	if files {
		for _, route := range []webhookRoute{
			{"", "/webhook/files/{path...}", "fallback"},
			{"GET", "/webhook/files/{path...}", "get"},
			{"HEAD", "/webhook/files/{name}", "head"},
			{"OPTIONS", "/webhook/files/{path...}", "options"},
			{"PROPFIND", "/webhook/files/{path...}", "propfind"},
		} {
			if err := s.Mux.Register(route.method, route.path, route.name); err != nil {
				return err
			}
		}
	}
	if !tools {
		return nil
	}
	if err := s.Mux.Register("GET", "/webhook/started", "started"); err != nil {
		return err
	}
	if err := s.Mux.Register("POST", "/webhook/check-message", "check-message"); err != nil {
		return err
	}
	for _, method := range []string{"GET", "POST", "PUT", "PATCH", "DELETE"} {
		if err := s.Mux.Register(method, "/webhook/items/{name}", "item"); err != nil {
			return err
		}
	}
	if err := s.Mux.Register("GET", "/webhook/items/current", "current"); err != nil {
		return err
	}
	return nil
}

func greetingHandler(s WebhookServer) WebhookHTTPHandler {
	if len(s.Mux.routes) == 0 {
		return reviewHTTPWebhook
	}
	return requireWebhookStarted(s.Started, greetingTool)
}

// Example middleware applies to each of the explicitly registered routes.
func requireWebhookStarted(started *WebhookStarted, next WebhookHTTPHandler) WebhookHTTPHandler {
	return func(ctx context.Context, req WebhookRequest, body []byte) (int, []byte) {
		if started.StartedChecker() != nil {
			return http.StatusServiceUnavailable, nil
		}
		return next(ctx, req, body)
	}
}

func greetingTool(ctx context.Context, req WebhookRequest, body []byte) (int, []byte) {
	switch req.Route {
	case "response":
		return req.Respond(greetingResponse(req.PathValue("kind")))
	case "review":
		return reviewHTTPWebhook(ctx, req, body)
	case "started":
		return http.StatusOK, []byte(`{"started":true}`)
	case "head":
		return http.StatusOK, []byte(`{"head":true}`)
	case "get", "options", "propfind", "fallback":
		method := req.Method
		switch method {
		case "HEAD":
			method = "GET"
		case "POST", "PUT", "PATCH":
			var fields map[string]json.RawMessage
			if !decodeReview(body, &fields) || fields == nil {
				return http.StatusBadRequest, nil
			}
		}
		// Diagnostic only. No filesystem reads or other side effects.
		return http.StatusOK, []byte(`{"path":"` + req.PathValue("path") + `","method":"` + method + `","route":"` + req.Route + `"}`)
	case "current":
		return http.StatusOK, []byte(`{"current":true}`)
	case "item", "check-message":
		prefix := "{"
		if req.Route == "item" {
			method := req.Method
			if method == http.MethodHead {
				method = http.MethodGet
			}
			// Both values are restricted by the mux to JSON-safe ASCII.
			prefix += `"name":"` + req.PathValue("name") + `","method":"` + method + `"`
			if method == http.MethodGet || method == http.MethodDelete {
				return http.StatusOK, []byte(prefix + "}")
			}
			prefix += ","
		}
		var fields map[string]json.RawMessage
		if !decodeReview(body, &fields) || fields == nil {
			return http.StatusBadRequest, nil
		}
		var message string
		if decodeReview(fields["message"], &message) && strings.Trim(message, " \t\r\n\f") != "" && utf8.RuneCountInString(message) <= 80 {
			return http.StatusOK, []byte(prefix + `"valid":true}`)
		}
		return http.StatusOK, []byte(prefix + `"valid":false}`)
	default:
		return http.StatusNotFound, nil
	}
}

// This fixture selects fixed responses. It never echoes client data to
// headers or derives a metric label from a request parameter.
func greetingResponse(kind string) WebhookResponse {
	switch kind {
	case "text":
		return WebhookResponse{Code: 200, Media: WebhookText, Body: []byte("ready ✓\n"), Headers: []WebhookField{
			{"Cache-Control", "no-store"}, {"ETag", "\"v1\""}, {"X-Worker", "controller"},
		}}
	case "accepted":
		return WebhookResponse{Code: 202, Body: []byte(`{"accepted":true}`), Headers: []WebhookField{{"X-Result", "queued"}}}
	case "empty":
		return WebhookResponse{Code: 204, Headers: []WebhookField{{"X-Result", "empty"}}}
	case "busy":
		return WebhookResponse{Code: 429, Media: WebhookText, Body: []byte("busy\n"), Headers: []WebhookField{{"Retry-After", "3"}}}
	case "unavailable":
		return WebhookResponse{Code: 503, Body: []byte(`{"ready":false}`), Headers: []WebhookField{{"Retry-After", "5"}}}
	}
	// Invalid results exercise all-or-nothing reply validation.
	reply := WebhookResponse{Code: 200, Body: []byte(`{"private":true}`), Headers: []WebhookField{{"X-Result", "private"}}}
	switch kind {
	case "inject":
		reply.Headers = append(reply.Headers, WebhookField{"X-App-Unsafe", "private\r\nX-Leak: private"})
	case "reserved":
		reply.Headers = append(reply.Headers, WebhookField{"Content-Length", "0"})
	case "duplicate":
		reply.Headers = append(reply.Headers, WebhookField{"x-result", "duplicate"})
	case "overflow":
		for i := range 8 {
			reply.Headers = append(reply.Headers, WebhookField{fmt.Sprintf("X-App-Item-%d", i), strings.Repeat("x", 512)})
		}
	case "oversized":
		reply.Headers = append(reply.Headers, WebhookField{"X-App-Item", strings.Repeat("x", 513)})
	case "invalid-empty":
		reply.Code = 204
	case "invalid-code":
		reply.Code = 999
	default:
		return WebhookResponse{Code: 404}
	}
	return reply
}

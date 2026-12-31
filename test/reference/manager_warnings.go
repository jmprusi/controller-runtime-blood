package main

import (
	"net/http"
	"strings"

	utilnet "k8s.io/apimachinery/pkg/util/net"
)

// APIWarning is one accepted Kubernetes Warning header value. Agent and Text
// are untrusted server input that may contain sensitive data. They are never
// included in the CLI log and are omitted by the default JSON encoder.
type APIWarning struct {
	Code  int    `json:"code"`
	Agent string `json:"-"`
	Text  string `json:"-"`
}

type apiWarningCLIKey struct{}

type apiWarningLog struct {
	Event string `json:"event"`
	Code  int    `json:"code"`
}

type apiWarningSink struct {
	inbox chan<- APIWarning
	cli   chan<- any
}

// WithWarnings replaces the manager's inbox for direct operations on this
// view only. A nil channel silences the view. Discovery and HTTP connections
// remain shared. Background informers and Event recorders keep the manager
// sink. Keep the application channel open until all direct calls have joined.
func (c *OperatorClient) WithWarnings(inbox chan<- APIWarning) *OperatorClient {
	view, api := *c, *c.api
	api.warnings = nil
	if inbox != nil {
		api.warnings = &apiWarningSink{inbox: inbox}
	}
	view.api = &api
	return &view
}

// Called only after ParseWarningHeader validated the syntax. Preserve the
// native inbox's additional limit on the unescaped text before RFC 2047
// decoding, including the case where a long encoded word shrinks on decode.
func warningTextTooLong(field, agent string) bool {
	if len(field) <= 2048 {
		return false
	}
	// Three digits, SP, agent, SP, opening quote.
	raw := strings.TrimSpace(field)[6+len(agent):]
	n := 0
	for i := 0; i < len(raw); i++ {
		switch raw[i] {
		case '"':
			return false
		case '\\':
			i++
		}
		n++
		if n > 2048 {
			return true
		}
	}
	return false
}

// Only the final attempt reaches this point. Use the same parser as
// client-go, with a bounded per-response budget. An invalid suffix cannot
// discard earlier entries or suppress a different Warning field. Never
// retain parser errors, request headers, URLs or response bodies.
func (sink *apiWarningSink) observe(resp *http.Response) {
	if sink == nil || resp.StatusCode < 200 || resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return
	}
	budget, remaining := 8192, 16
	for _, field := range resp.Header.Values("Warning") {
		if len(field) > budget {
			return
		}
		budget -= len(field)
		for field != "" {
			w, rest, err := utilnet.ParseWarningHeader(field)
			if err != nil {
				break
			}
			oversized := len(w.Agent) > 256 || len(w.Text) > 2048 || warningTextTooLong(field, w.Agent)
			field = rest
			if oversized {
				continue
			}
			if sink.cli != nil {
				if !offerLog[any](sink.cli, apiWarningLog{Event: "api-warning", Code: w.Code}) {
					return
				}
			} else if !offerLog(sink.inbox, APIWarning{Code: w.Code, Agent: strings.Clone(w.Agent), Text: w.Text}) {
				return
			}
			remaining--
			if remaining == 0 {
				return
			}
		}
	}
}

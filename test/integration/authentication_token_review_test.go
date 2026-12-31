//go:build offline

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	auth "k8s.io/api/authentication/v1"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/authentication"
)

const reviewPrivate = "fixture-private-"
const reviewChild = "GO_TOKEN_REVIEW_FIXTURE"

type tokenInput struct {
	Media string `json:"media"`
	Body  string `json:"body"`
}

type tokenOutput struct {
	Code int            `json:"code"`
	Body map[string]any `json:"body"`
}

type tokenScenario struct {
	name                    string
	input                   tokenInput
	version, uid            string
	authenticated, audience bool
	reason                  string
}

func tokenReviews(t *testing.T) []tokenScenario {
	t.Helper()
	const v1 = "authentication.k8s.io/v1"
	const beta = "authentication.k8s.io/v1beta1"
	const uid = "review-123"
	const media = "application/json"
	input := func(version, id, secret string, audiences ...string) tokenInput {
		request := map[string]any{}
		if version != "" {
			request["apiVersion"] = version
			request["kind"] = "TokenReview"
		}
		if id != "" {
			request["metadata"] = map[string]any{"uid": id, "name": "untrusted-display-name"}
		}
		spec := map[string]any{"token": reviewPrivate + secret}
		if audiences != nil {
			spec["audiences"] = audiences
		}
		request["spec"] = spec
		raw, err := json.Marshal(request)
		if err != nil {
			t.Fatal(err)
		}
		return tokenInput{media, string(raw)}
	}
	var cases []tokenScenario
	for _, version := range []string{v1, beta} {
		prefix := strings.TrimPrefix(version, "authentication.k8s.io/") + "-"
		cases = append(cases,
			tokenScenario{prefix + "allow", input(version, uid, "accept", "other", "api"), version, uid, true, true, ""},
			tokenScenario{prefix + "no-uid", input(version, "", "accept"), version, "", true, false, ""},
			tokenScenario{prefix + "deny", input(version, uid, "deny", "api"), version, uid, false, false, ""},
			tokenScenario{prefix + "mismatch", input(version, uid, "accept", "other"), version, uid, false, false, "not recognized"},
			tokenScenario{prefix + "backend", input(version, uid, "error", "api"), version, uid, false, false, "backend unavailable"},
		)
	}
	exact := input(v1, uid, "accept")
	exact.Body += strings.Repeat(" ", (1<<20)-len(exact.Body))
	below := exact
	below.Body = below.Body[:len(below.Body)-1]
	return append(cases,
		tokenScenario{"implicit-v1", input("", "", "accept", []string{}...), v1, "", true, false, ""},
		tokenScenario{"unknown-token", input(v1, uid, "unknown"), v1, uid, false, false, "not recognized"},
		tokenScenario{"below-limit", below, v1, uid, true, false, ""},
		tokenScenario{name: "at-limit", input: exact, reason: "request entity is too large; limit is 1048576 bytes"},
		tokenScenario{name: "empty-body", input: tokenInput{media, ""}, reason: "request body is empty"},
		tokenScenario{name: "missing-token", input: tokenInput{media, `{"metadata":{"uid":"review-123"},"spec":{}}`}, reason: "token is empty"},
		tokenScenario{name: "empty-token", input: tokenInput{media, `{"spec":{"token":""}}`}, reason: "token is empty"},
		tokenScenario{name: "wrong-token-type", input: tokenInput{media, `{"spec":{"token":17}}`}, reason: "*"},
		tokenScenario{name: "wrong-audiences", input: tokenInput{media, `{"spec":{"token":"fixture-private-accept","audiences":[false]}}`}, reason: "*"},
		tokenScenario{name: "malformed", input: tokenInput{media, `{`}, reason: "*"},
		tokenScenario{name: "media", input: tokenInput{"application/json; charset=utf-8", input(v1, uid, "accept").Body}, reason: "*"},
	)
}

func serveTokenReviews(t *testing.T, cases []tokenScenario) {
	t.Helper()
	// authentication.Webhook derives its logger from the process-wide Log.
	// Set it only inside this dedicated test subprocess so other oracles
	// never inherit the capture or depend on when this test runs.
	var logs bytes.Buffer
	ctrllog.Log = logr.FromSlogHandler(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.Level(-8)}))
	type contextMarker struct{}
	var calls int
	hook := authentication.Webhook{
		WithContextFunc: func(ctx context.Context, r *http.Request) context.Context {
			return context.WithValue(ctx, contextMarker{}, r.URL.Path)
		},
		Handler: authentication.HandlerFunc(func(ctx context.Context, req authentication.Request) authentication.Response {
			calls++
			if ctx.Value(contextMarker{}) != "/authenticate" {
				t.Fatal("missing webhook request context")
			}
			user := auth.UserInfo{Username: "fixture-user", UID: "user-42", Groups: []string{"team-blue", "readers"}, Extra: map[string]auth.ExtraValue{"scopes.test": {"read", "list"}}}
			switch req.Spec.Token {
			case reviewPrivate + "accept":
				if len(req.Spec.Audiences) == 0 {
					return authentication.Authenticated("", user)
				}
				if slices.Contains(req.Spec.Audiences, "api") {
					return authentication.ReviewResponse(true, user, "", "api")
				}
			case reviewPrivate + "deny":
				return authentication.Unauthenticated("", user)
			case reviewPrivate + "error":
				return authentication.Errored(errors.New("backend unavailable"))
			}
			return authentication.Unauthenticated("not recognized", user)
		}),
	}
	var replies []tokenOutput
	for _, tc := range cases {
		req := httptest.NewRequest(http.MethodPost, "/authenticate", strings.NewReader(tc.input.Body))
		if tc.input.Body == "" {
			// A real server delivers an absent POST body as http.NoBody.
			req.Body = http.NoBody
		}
		req.Header.Set("Content-Type", tc.input.Media)
		req.Header.Set("Authorization", "Bearer "+reviewPrivate+"authorization")
		rr := httptest.NewRecorder()
		expectedCalls := calls
		hook.ServeHTTP(rr, req)
		if tc.version != "" {
			expectedCalls++
		}
		if calls != expectedCalls {
			t.Fatalf("%s: wrong handler call count", tc.name)
		}
		out := tokenOutput{Code: rr.Code}
		if json.Unmarshal(rr.Body.Bytes(), &out.Body) != nil {
			t.Fatalf("%s: malformed TokenReview response", tc.name)
		}
		replies = append(replies, out)
	}
	if logs.Len() == 0 || strings.Contains(logs.String(), reviewPrivate) {
		t.Fatal("missing authentication logs or credentials disclosed")
	}
	if err := json.NewEncoder(os.Stdout).Encode(replies); err != nil {
		t.Fatal("encode oracle replies")
	}
}

func TestAuthenticationTokenReview(t *testing.T) {
	cases := tokenReviews(t)
	if os.Getenv(reviewChild) == "1" {
		serveTokenReviews(t, cases)
		return
	}
	for _, host := range []string{"upstream", "bloodclient"} {
		t.Run(host, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			var replies []tokenOutput
			if host == "upstream" {
				path, err := os.Executable()
				if err != nil {
					t.Fatal(err)
				}
				cmd := exec.CommandContext(ctx, path, "-test.run=^TestAuthenticationTokenReview$")
				cmd.Env = []string{"GOMAXPROCS=2", "GORACE=atexit_sleep_ms=0", reviewChild + "=1"}
				raw, err := cmd.CombinedOutput()
				if bytes.Contains(raw, []byte(reviewPrivate)) {
					t.Fatal("authentication reply or diagnostic disclosed private input")
				}
				if err != nil || json.NewDecoder(bytes.NewReader(raw)).Decode(&replies) != nil || len(replies) != len(cases) {
					t.Fatalf("invalid oracle output: %v", err)
				}
			}
			for i, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					var out tokenOutput
					if host == "upstream" {
						out = replies[i]
					} else {
						cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--token-review")
						data, err := json.Marshal(tc.input)
						if err != nil {
							t.Fatal(err)
						}
						cmd.Stdin = bytes.NewReader(data)
						var logs bytes.Buffer
						cmd.Stderr = &logs
						raw, err := cmd.Output()
						if bytes.Contains(raw, []byte(reviewPrivate)) || bytes.Contains(logs.Bytes(), []byte(reviewPrivate)) {
							t.Fatal("authentication reply or logs disclosed private input")
						}
						if err != nil || logs.Len() != 0 || json.Unmarshal(raw, &out) != nil {
							t.Fatalf("invalid webhook adapter result: %v", err)
						}
					}
					meta := map[string]any{}
					if tc.uid != "" {
						meta["uid"] = tc.uid
					}
					status := map[string]any{"user": map[string]any{}}
					if tc.authenticated {
						status["authenticated"] = true
						status["user"] = map[string]any{"username": "fixture-user", "uid": "user-42", "groups": []any{"team-blue", "readers"}, "extra": map[string]any{"scopes.test": []any{"read", "list"}}}
					}
					if tc.audience {
						status["audiences"] = []any{"api"}
					}
					if tc.reason == "*" {
						// Upstream exposes decoder/media error text. Native handlers may
						// substitute a fixed diagnostic instead of reflecting input.
						fields, _ := out.Body["status"].(map[string]any)
						problem, _ := fields["error"].(string)
						if strings.TrimSpace(problem) == "" {
							t.Fatal("expected a safe rejection diagnostic")
						}
						status["error"] = problem
					} else if tc.reason != "" {
						status["error"] = tc.reason
					}
					expected := map[string]any{"metadata": meta, "spec": map[string]any{}, "status": status}
					if tc.version != "" {
						expected["kind"] = "TokenReview"
						expected["apiVersion"] = tc.version
					}
					if out.Code != 200 || !reflect.DeepEqual(out.Body, expected) {
						t.Fatalf("unexpected TokenReview envelope or decision, HTTP %d", out.Code)
					}
				})
			}
		})
	}
}

package main

import (
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestClientOpenAPIV3(t *testing.T) {
	const schema = "  " + `{"openapi":"3.0.10","paths":{},"components":{"schemas":{}},
 "extras":[{"example":9007199254740993},1e+400,{"$ref":"https://external.invalid/no-fetch"}]}` + "\n"
	for version, path := range map[string]string{"v1": "/openapi/v3/api/v1", "apps/v1": "/openapi/v3/apis/apps/v1"} {
		calls := 0
		c := subresourceClient(func(req *http.Request) (*http.Response, error) {
			calls++
			if req.Method != "GET" || req.URL.RequestURI() != path || req.Header.Get("Accept") != "application/json" || req.ContentLength != 0 {
				t.Fatal("unexpected OpenAPI request")
			}
			return discoveryReply(200, schema), nil
		})
		for _, unsafe := range []string{"", "v2", "../v1", "apps/v1/other", "apps/v1?arg", "Apps/v1", "group/", "/v1"} {
			if _, err := c.OpenAPIV3(t.Context(), unsafe); err == nil {
				t.Fatalf("invalid version %q", unsafe)
			}
		}
		raw, err := c.OpenAPIV3(t.Context(), version)
		if err != nil || string(raw) != schema || calls != 1 {
			t.Fatalf("document changed or unexpected requests: %d, %v", calls, err)
		}
	}
}

func TestClientOpenAPIV3RejectsMalformed(t *testing.T) {
	for _, doc := range []string{
		`{"openapi":"3.0.0","paths":{},"components":{"schemas":{}}, "ext":[{"a":1,"\u0061":2}]}`,
		`{"openapi":"3.0.0","paths":{},"components":{"schemas":{}},"\u0070aths":{}}`,
		`{"openapi":"3.0.0","paths":[],"components":{"schemas":{}}}`,
		`{"openapi":"3.0.0","paths":{},"components":{"schemas":null}}`,
		`{"openapi":"3.0.0","components":{"schemas":{}}}`,
		`{"openapi":"3.0.00","paths":{},"components":{"schemas":{}}}`,
		`{"openapi":"3.1.0","paths":{},"components":{"schemas":{}}}`,
	} {
		if validOpenAPIV3([]byte(doc)) {
			t.Fatal("accepted malformed OpenAPI")
		}
	}
}

func TestClientOpenAPIV3Status(t *testing.T) {
	for _, test := range []struct {
		code      int
		body      string
		effective int32
	}{
		{429, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"TooManyRequests","code":429}`, 429},
		{200, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Forbidden","code":403}`, 403},
		{403, `{"kind":"Other","code":429,"message":"sensitive","reason":"sensitive"}`, 403},
	} {
		calls := 0
		c := subresourceClient(func(req *http.Request) (*http.Response, error) {
			calls++
			res := discoveryReply(test.code, test.body)
			res.Header = http.Header{"Retry-After": {"3"}}
			return res, nil
		})
		raw, err := c.OpenAPIV3(t.Context(), "v1")
		var api *APIError
		if raw != nil || calls != 1 || !errors.As(err, &api) || api.Code != test.effective || api.RetryAfter != 3*time.Second || strings.Contains(err.Error(), "sensitive") {
			t.Fatalf("unexpected error status: %v", err)
		}
	}
}

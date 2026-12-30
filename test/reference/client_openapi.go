package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
)

const openAPILimit = 8 << 20

// OpenAPIV3 reads one Kubernetes group/version directly from the authenticated
// server. It never follows schema references or an index-supplied URL.
func (c *OperatorClient) OpenAPIV3(ctx context.Context, version string) (json.RawMessage, error) {
	if err := validateAPIVersion(version); err != nil {
		return nil, err
	}
	path := "/openapi/v3/apis/" + version
	if version == "v1" {
		path = "/openapi/v3/api/v1"
	}
	raw, err := c.api.callBounded(ctx, http.MethodGet, path, "", "application/json", nil, nil, openAPILimit)
	if err != nil {
		// Only a validated failure Status may supply diagnostics from the server.
		if failure, ok := err.(*APIError); ok && !failure.structured {
			return nil, &APIError{HTTPCode: failure.HTTPCode, Code: int32(failure.HTTPCode), Message: "API request failed", RetryAfter: failure.RetryAfter}
		}
		return nil, err
	}
	if !validOpenAPIV3(raw) {
		return nil, fmt.Errorf("invalid Kubernetes OpenAPI 3.0 document")
	}
	return raw, nil
}

// Validate structure and decoded key uniqueness without converting numeric
// tokens to floats. Schema interpretation belongs to the consuming generator.
func validOpenAPIV3(raw []byte) bool {
	root, err := childJSON(raw)
	if err != nil {
		return false
	}
	version, _ := root["openapi"].(string)
	patch, ok := strings.CutPrefix(version, "3.0.")
	if !ok || patch == "" || len(patch) > 1 && patch[0] == '0' {
		return false
	}
	for i := range len(patch) {
		if patch[i] < '0' || patch[i] > '9' {
			return false
		}
	}
	_, paths := root["paths"].(map[string]any)
	components, _ := root["components"].(map[string]any)
	_, schemas := components["schemas"].(map[string]any)
	return paths && schemas
}

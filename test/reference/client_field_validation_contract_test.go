//go:build fieldvalidation

package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestScopedFieldValidationBlood(t *testing.T) {
	binary := os.Getenv("FIELD_VALIDATION_CLIENT")
	if binary == "" {
		binary = "../../.build/bloodclient"
	}
	checkValidationWire(t, func(ctx context.Context, host string) error {
		cmd := exec.CommandContext(ctx, binary, "--field-validation", strings.TrimPrefix(host, "http://127.0.0.1:"))
		cmd.Env = []string{"PATH="}
		output, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("field validation adapter: %w: %s", err, output)
		}
		if strings.TrimSpace(string(output)) != "ok" {
			return fmt.Errorf("unexpected field validation output: %q", output)
		}
		return nil
	})
}

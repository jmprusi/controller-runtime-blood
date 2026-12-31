//go:build attachedclient

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestAttachedClientBlood(t *testing.T) {
	binary := os.Getenv("ATTACHED_CLIENT")
	if binary == "" {
		binary = "../../.build/bloodclient"
	}
	checkAttachedClient(t, func(ctx context.Context, source string, input attachedInput) error {
		body, err := json.Marshal(input)
		if err != nil {
			return err
		}
		cmd := exec.CommandContext(ctx, binary, "--attached-client", "--kubeconfig="+source)
		cmd.Env = []string{"PATH="}
		cmd.Stdin = bytes.NewReader(body)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		output, err := cmd.Output()
		if err != nil {
			return fmt.Errorf("attached client adapter failed: %w (stderr bytes %d)", err, stderr.Len())
		}
		if stderr.Len() != 0 || strings.TrimSpace(string(output)) != "ok" {
			return errors.New("unexpected attached client adapter output")
		}
		return nil
	})
}

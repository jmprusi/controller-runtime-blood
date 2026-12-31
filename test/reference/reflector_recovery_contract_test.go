//go:build reflectorrecovery

package main

import (
	"bytes"
	"context"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"testing"
)

func TestReflectorRecoveryBlood(t *testing.T) {
	binary := os.Getenv("REFLECTOR_RECOVERY_CLIENT")
	if binary == "" {
		binary = "../../.build/bloodclient"
	}
	checkReflectorRecovery(t, func(ctx context.Context, endpoint string, out *os.File) error {
		server, err := url.Parse(endpoint)
		if err != nil {
			return err
		}
		cmd := exec.CommandContext(ctx, binary, "--reflector-recovery", server.Port())
		cmd.Env = []string{"PATH="}
		cmd.Stdout = out
		var diagnostics bytes.Buffer
		cmd.Stderr = &diagnostics
		if err := cmd.Run(); err != nil || diagnostics.Len() != 0 {
			return fmt.Errorf("reflector adapter returned %v, stderr bytes %d", err, diagnostics.Len())
		}
		return nil
	})
}

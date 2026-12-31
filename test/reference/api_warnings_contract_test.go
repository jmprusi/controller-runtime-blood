//go:build apiwarnings

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestAPIWarningsBlood(t *testing.T) {
	binary := os.Getenv("API_WARNINGS_CLIENT")
	if binary == "" {
		binary = "../../.build/bloodclient"
	}
	checkAPIWarnings(t, func(ctx context.Context, host string, ca []byte, denied bool, want []observedWarning) error {
		input := struct {
			CA     string            `json:"ca"`
			Token  string            `json:"token"`
			Denied bool              `json:"denied"`
			Want   []observedWarning `json:"want"`
		}{Denied: denied, Want: want}
		if len(ca) != 0 {
			dir := t.TempDir()
			input.CA = filepath.Join(dir, "ca.crt")
			input.Token = filepath.Join(dir, "token")
			if err := os.WriteFile(input.CA, ca, 0600); err != nil {
				return err
			}
			if err := os.WriteFile(input.Token, []byte(warningToken), 0600); err != nil {
				return err
			}
		}
		body, err := json.Marshal(input)
		if err != nil {
			return err
		}
		// Compare inside the test adapter so neither mismatches nor successful
		// traces send arbitrary server-supplied warning text to stdout/stderr.
		cmd := exec.CommandContext(ctx, binary, "--api-warnings", strings.TrimPrefix(host, "http://127.0.0.1:"))
		cmd.Env = []string{"PATH="}
		cmd.Stdin = bytes.NewReader(body)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		output, err := cmd.Output()
		if err != nil {
			if strings.Contains(stderr.String(), "TLS handshake or certificate verification failed") {
				return errors.New("fixture TLS failed")
			}
			for i := 0; i <= len(want); i++ {
				for _, fault := range []string{"missing", "different", "extra"} {
					if strings.Contains(stderr.String(), fmt.Sprintf("warning index %d %s", i, fault)) {
						return fmt.Errorf("%s warning at %d", fault, i)
					}
				}
			}
			return fmt.Errorf("API warning adapter failed: %w (stderr bytes %d)", err, stderr.Len())
		}
		if stderr.Len() != 0 || strings.TrimSpace(string(output)) != "ok" {
			return errors.New("unexpected API warning adapter output")
		}
		return nil
	})
}

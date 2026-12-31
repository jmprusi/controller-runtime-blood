//go:build warningcallback

package main

import (
	"bufio"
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

// The callback emits fixed gate names only. Compare the untrusted header
// values inside the adapter and never copy them to test diagnostics.
func TestWarningCallbackBlood(t *testing.T) {
	binary := os.Getenv("WARNING_CALLBACK_CLIENT")
	if binary == "" {
		binary = "../../.build/bloodclient"
	}
	checkWarningCallback(t, func(ctx context.Context, host string, ca []byte, want callbackWarnings, release func(string) error) error {
		dir := t.TempDir()
		input := struct {
			callbackWarnings
			Dir   string `json:"dir"`
			CA    string `json:"ca"`
			Token string `json:"token"`
		}{callbackWarnings: want, Dir: dir}
		if len(ca) > 0 {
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
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		cmd := exec.CommandContext(ctx, binary, "--warning-callback", strings.TrimPrefix(host, "http://127.0.0.1:"))
		cmd.Env = []string{"PATH="}
		cmd.Stdin = bytes.NewReader(body)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.StdoutPipe()
		if err != nil {
			return err
		}
		if err := cmd.Start(); err != nil {
			return err
		}
		lines := bufio.NewScanner(out)
		drive := func() error {
			for _, phase := range []string{"page", "status"} {
				if !lines.Scan() || lines.Text() != phase {
					return fmt.Errorf("missing %s callback gate", phase)
				}
				if err := release(phase); err != nil {
					return err
				}
				if err := os.WriteFile(filepath.Join(dir, phase), []byte("continue"), 0600); err != nil {
					return err
				}
			}
			if !lines.Scan() || lines.Text() != "ok" || lines.Scan() {
				return errors.New("unexpected warning callback result")
			}
			return lines.Err()
		}
		err = drive()
		if err != nil {
			cancel()
		}
		waitErr := cmd.Wait()
		if err != nil {
			return fmt.Errorf("%w (adapter %v, stderr bytes %d)", err, waitErr, stderr.Len())
		}
		if waitErr != nil || stderr.Len() != 0 {
			return fmt.Errorf("unclean adapter shutdown (%v, stderr bytes %d)", waitErr, stderr.Len())
		}
		return nil
	})
}

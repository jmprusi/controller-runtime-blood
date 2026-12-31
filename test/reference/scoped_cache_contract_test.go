//go:build scopedcache

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"testing"
)

func TestScopedCacheBlood(t *testing.T) {
	binary := os.Getenv("SCOPED_CACHE_CLIENT")
	if binary == "" {
		binary = "../../.build/bloodclient"
	}
	checkScopedCache(t, func(ctx context.Context, endpoint string, emit func(scopedReport) error) error {
		u, err := url.Parse(endpoint)
		if err != nil {
			return err
		}
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		cmd := exec.CommandContext(ctx, binary, "--scoped-cache", u.Port())
		cmd.Env = []string{"PATH="}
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
		finished := false
		for lines.Scan() {
			if finished {
				err = errors.New("output after scoped cache shutdown")
				break
			}
			if lines.Text() == "ok" {
				finished = true
				continue
			}
			var report scopedReport
			if err = json.Unmarshal(lines.Bytes(), &report); err != nil {
				break
			}
			if err = emit(report); err != nil {
				break
			}
		}
		if err == nil {
			err = lines.Err()
		}
		if err != nil {
			cancel()
		}
		waitErr := cmd.Wait()
		if err != nil {
			return err
		}
		if waitErr != nil {
			return fmt.Errorf("scoped cache adapter: %w (stderr bytes %d)", waitErr, stderr.Len())
		}
		if !finished || stderr.Len() != 0 {
			return errors.New("expected clean scoped cache shutdown")
		}
		return nil
	})
}

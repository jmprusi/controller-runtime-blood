//go:build certwatch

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
	"testing"
)

// The adapter reads the private directory name once on stdin. The driver
// atomically advances "step" after each verified handshake. Only public
// certificate hashes, callback counts and outcomes leave the child.
func TestServingWatcherBlood(t *testing.T) {
	binary := os.Getenv("CERTWATCH_CLIENT")
	if binary == "" {
		binary = "../../.build/bloodclient"
	}
	checkServingWatcher(t, func(ctx context.Context, dir, address string, drive func(servingStep) error) error {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		cmd := exec.CommandContext(ctx, binary, "--serving-watcher", address)
		cmd.Env = []string{"PATH="}
		cmd.Stdin = bytes.NewBufferString(dir)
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
		err = drive(func(phase string) (servingReport, error) {
			var report servingReport
			if err := replaceServingFile(dir, "step", []byte(phase)); err != nil {
				return report, err
			}
			if !lines.Scan() {
				return report, errors.New("missing serving watcher report")
			}
			if json.Unmarshal(lines.Bytes(), &report) != nil {
				return report, errors.New("invalid serving watcher report")
			}
			return report, nil
		})
		if err == nil {
			err = replaceServingFile(dir, "step", []byte("finish"))
		}
		if err == nil && lines.Scan() {
			err = errors.New("unexpected serving watcher output")
		}
		if err == nil {
			err = lines.Err()
		}
		if err != nil {
			cancel()
		}
		waitErr := cmd.Wait()
		if err != nil {
			return fmt.Errorf("%w (adapter %v, stderr bytes %d)", err, waitErr, stderr.Len())
		}
		if waitErr != nil || stderr.Len() != 0 {
			return fmt.Errorf("unclean serving watcher shutdown (%v, stderr bytes %d)", waitErr, stderr.Len())
		}
		return nil
	})
}

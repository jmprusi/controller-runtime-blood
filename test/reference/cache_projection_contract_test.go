//go:build cacheprojection

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestCacheProjectionBlood(t *testing.T) {
	binary := os.Getenv("CACHE_PROJECTION_CLIENT")
	if binary == "" {
		binary = "../../.build/bloodclient"
	}
	checkCacheProjection(t, func(ctx context.Context, file, left, right string) (cacheProjectionResult, error) {
		var out cacheProjectionResult
		cmd := exec.CommandContext(ctx, binary, "--cache-projection", "--kubeconfig="+file)
		cmd.Env = []string{"PATH="}
		cmd.Stdin = strings.NewReader(left + "+" + right)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		response, err := cmd.Output()
		if err != nil {
			return out, fmt.Errorf("cache projection adapter failed: %w (stderr bytes %d)", err, stderr.Len())
		}
		if stderr.Len() != 0 || !json.Valid(response) {
			return out, fmt.Errorf("unexpected adapter output (%d bytes, stderr %d)", len(response), stderr.Len())
		}
		decoder := json.NewDecoder(bytes.NewReader(response))
		decoder.DisallowUnknownFields()
		err = decoder.Decode(&out)
		return out, err
	})
}

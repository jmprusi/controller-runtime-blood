//go:build protobufbinding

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

func TestProtobufBindingBlood(t *testing.T) {
	binary := os.Getenv("PROTOBUF_BINDING_CLIENT")
	if binary == "" {
		binary = "../../.build/bloodclient"
	}
	checkProtobufBinding(t, func(ctx context.Context, host string, in bindingProbe) (bindingReply, error) {
		body, err := json.Marshal(in)
		if err != nil {
			return bindingReply{}, err
		}
		cmd := exec.CommandContext(ctx, binary, "--protobuf-binding", strings.TrimPrefix(host, "http://127.0.0.1:"))
		cmd.Env = []string{"PATH="}
		cmd.Stdin = bytes.NewReader(body)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		response, err := cmd.Output()
		if err != nil {
			return bindingReply{}, fmt.Errorf("binding adapter failed: %w (stderr bytes %d)", err, stderr.Len())
		}
		var out bindingReply
		if err := json.Unmarshal(response, &out); err != nil {
			return out, err
		}
		if stderr.Len() != 0 || len(out.Body) == 0 {
			return out, fmt.Errorf("unexpected binding adapter output (%d bytes, stderr %d)", len(response), stderr.Len())
		}
		return out, nil
	})
}

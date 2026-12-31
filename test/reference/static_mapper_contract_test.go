//go:build staticmapper

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestStaticMapperBlood(t *testing.T) {
	binary := os.Getenv("STATIC_MAPPER_CLIENT")
	if binary == "" {
		binary = "../../.build/bloodclient"
	}
	checkStaticMapper(t, func(ctx context.Context, endpoint string, lists []metav1.APIResourceList) (staticMapReport, error) {
		var result staticMapReport
		server, err := url.Parse(endpoint)
		if err != nil {
			return result, err
		}
		body, err := json.Marshal(lists)
		if err != nil {
			return result, err
		}
		cmd := exec.CommandContext(ctx, binary, "--static-mapper", server.Port())
		cmd.Env = []string{"PATH="}
		cmd.Stdin = bytes.NewReader(body)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		response, err := cmd.Output()
		if err != nil {
			return result, fmt.Errorf("static mapper failed: %w (stderr bytes %d)", err, stderr.Len())
		}
		if stderr.Len() != 0 || !json.Valid(response) {
			return result, fmt.Errorf("unexpected adapter output (%d bytes, stderr %d)", len(response), stderr.Len())
		}
		decoder := json.NewDecoder(bytes.NewReader(response))
		decoder.DisallowUnknownFields()
		err = decoder.Decode(&result)
		return result, err
	})
}

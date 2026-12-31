//go:build fakeelection

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"testing"
	"time"
)

func TestFakeElectionBlood(t *testing.T) {
	client := os.Getenv("FAKE_ELECTION_CLIENT")
	if client == "" {
		client = "../../.build/bloodclient"
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, client, "--fake-election")
	cmd.Env = []string{"PATH="}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil || stderr.Len() != 0 {
		t.Fatalf("adapter error: %v (stderr bytes %d)", err, stderr.Len())
	}
	var got []fakeElectionStep
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatal(err)
	}
	checkFakeElection(t, got)
}

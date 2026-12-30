package main

import (
	"fmt"
	"strings"
	"testing"
)

func TestLeaseGaugeFollowsAcquisitionAndLoss(t *testing.T) {
	var state lifecycle
	scrape := func() string {
		var out strings.Builder
		state.metrics(&out)
		return out.String()
	}
	state.leader.Store(1)
	if strings.Contains(scrape(), "leader_election_") {
		t.Fatal("unexpected leader-election series without an elector")
	}
	state.electionID = "mirror.example"
	for _, value := range []uint64{0, 1, 0} {
		state.leader.Store(value)
		text := scrape()
		if !strings.Contains(text, "# TYPE leader_election_master_status gauge\n") ||
			!strings.Contains(text, fmt.Sprintf("leader_election_master_status{name=\"mirror.example\"} %d\n", value)) ||
			!strings.Contains(text, fmt.Sprintf("mirror_manager_leader %d\n", value)) || strings.Contains(text, "leader_election_slowpath") {
			t.Fatalf("unexpected leader status for %d: %s", value, text)
		}
	}
}

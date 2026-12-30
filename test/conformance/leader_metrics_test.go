package conformance

import (
	"bytes"
	"io"
	"net/url"
	"strings"
	"syscall"
	"testing"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// The elector has a single series named after its Lease. Without election
// mirror_manager_leader remains 1 but there is no client-go elector.
func checkLeaderMetrics(t *testing.T, addr, id string, leader float64) {
	t.Helper()
	r := readRuntimeMetrics(addr)
	if r.err != nil {
		t.Fatal(r.err)
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(bytes.NewReader(r.body))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"mirror_manager_leader", "leader_election_master_status"} {
		family := families[name]
		if id == "" && name == "leader_election_master_status" {
			if family != nil {
				t.Fatal("elector metric present without election")
			}
			continue
		}
		if family == nil || family.GetHelp() == "" || family.GetType().String() != "GAUGE" || len(family.Metric) != 1 {
			t.Fatalf("want exactly one %s gauge, got %v", name, family)
		}
		m := family.Metric[0]
		if m.GetGauge().GetValue() != leader {
			t.Fatalf("%s=%v, want %v", name, m.GetGauge().GetValue(), leader)
		}
		if name == "mirror_manager_leader" {
			if len(m.Label) != 0 {
				t.Fatalf("unexpected mirror labels %v", m.Label)
			}
		} else if len(m.Label) != 1 || m.Label[0].GetName() != "name" || m.Label[0].GetValue() != id {
			t.Fatalf("wrong elector label %v, want Lease %q", m.Label, id)
		}
	}
	if families["leader_election_slowpath_total"] != nil {
		t.Fatal("unexpected slow-path metric for direct Lease operations")
	}
}

func TestLeaderElectionMetrics(t *testing.T) {
	binary := clientBinary(t)
	const discovery = "/apis/lab.example/v1"
	t.Run("disabled", func(t *testing.T) {
		a, _, addr := observedManager(t, binary, devController+" --watch", false)
		held := a.expect("GET", discovery, nil)
		checkLeaderMetrics(t, addr, "", 1)
		stopManager(a, syscall.SIGTERM, held)
	})
	t.Run("custom-name", func(t *testing.T) {
		a, _, addr := observedManager(t, binary, strings.Replace(electionArgs, "--leader-election-id=mirror", "--leader-election-id=dev.lock", 1), true)
		held := a.expect("GET", discovery, nil)
		checkLeaderMetrics(t, addr, "dev.lock", 0)
		stopManager(a, syscall.SIGTERM, held)
	})
	for name, extra := range map[string]string{"cold": "", "warm": " --cache --leader-election-warmup"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			a, _, addr := observedManager(t, binary, fastElection+extra, true)
			held := a.expect("GET", discovery, nil)
			checkLeaderMetrics(t, addr, "mirror", 0)
			io.WriteString(held.ResponseWriter, groupDiscovery)
			close(held.done)
			a.root = people
			var read, stream request
			if extra != "" {
				var page request
				read, page = warmupInitial(a, url.Values{"labelSelector": {label + "=true"}})
				page.ok(personList("root"))
				stream = a.watch("root")
			} else {
				read = a.leaseGet()
			}
			read.ok(existingLease("held", "other", oldTime))
			acquire := a.leaseGet()
			checkLeaderMetrics(t, addr, "mirror", 0)
			acquire.ok(existingLease("free", "", oldTime))
			patch, lease := a.leaseWrite("free", "mine", 3, 8, "")
			checkLeaderMetrics(t, addr, "mirror", 0)
			patch.ok(lease)
			if extra == "" {
				page := a.page("")
				checkLeaderMetrics(t, addr, "mirror", 1)
				page.ok(personList("root"))
				stream = a.watch("root")
			}
			renewed := a.leaseGet()
			checkLeaderMetrics(t, addr, "mirror", 1)
			renewed.ok(lease)
			patch, next := a.leaseWrite("mine", "renewed", 3, 8, lease["spec"].(object)["acquireTime"].(string))
			checkLeaderMetrics(t, addr, "mirror", 1)
			patch.ok(next)
			checkLeaderMetrics(t, addr, "mirror", 1)
			stopManager(a, syscall.SIGTERM, stream)
		})
	}
}

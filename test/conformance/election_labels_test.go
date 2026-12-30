package conformance

import (
	"reflect"
	"strings"
	"syscall"
	"testing"
)

func TestLeaderElectionLabels(t *testing.T) {
	binary := clientBinary(t)
	const (
		flag      = " --leader-election-label="
		flags     = flag + "team=Ops_A.2" + flag + "example.org/Shard-1=green" + flag + "example.org/empty="
		discovery = "/apis/lab.example/v1"
	)
	labels := object{"team": "Ops_A.2", "example.org/Shard-1": "green", "example.org/empty": ""}
	t.Run("takeover-renew-release", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "manager", fastElection+flags+" --leader-election-release-on-cancel", true)
		a.discover(discovery, groupDiscovery, people)
		// Admission may overwrite our labels or add unrelated ones. Each
		// merge patch should set only our configured keys using the latest RV.
		admit := func(l object) object {
			l["metadata"].(object)["labels"] = object{"team": "other", "unrelated": "preserve"}
			return l
		}
		a.leaseGet().ok(admit(existingLease("prior", "", oldTime)))
		acquire, owned := a.leaseWriteLabels("prior", "mine", 3, 8, "", labels)
		acquire.ok(admit(owned))
		stream := a.leaderWatch()
		a.leaseGet().ok(owned)
		renew, renewed := a.leaseWriteLabels("mine", "renewed", 3, 8, owned["spec"].(object)["acquireTime"].(string), labels)
		renew.ok(admit(renewed))

		if err := a.cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		read := a.leaseGet()
		disconnected(t, stream)
		for _, rv := range []string{"newer", "after-conflict"} {
			read.ok(admit(leaseObject(rv, renewed["spec"].(object))))
			write := a.expect("PATCH", leasePath, nil)
			body := readPatch(t, write.Request)
			spec, _ := body["spec"].(object)
			if len(body) != 2 || !reflect.DeepEqual(body["metadata"], object{"resourceVersion": rv, "labels": labels}) ||
				spec["holderIdentity"] != "" || spec["leaseDurationSeconds"] != float64(1) || spec["leaseTransitions"] != float64(8) {
				t.Fatalf("unexpected labeled release at %s: %v", rv, body)
			}
			if rv == "newer" {
				write.reject(409)
				read = a.leaseGet()
			} else {
				write.ok(leaseObject("released", spec))
			}
		}
		a.finish(false)
	})
	for _, command := range []string{"manager", "operator", "rollout", "assignments"} {
		t.Run("create-"+command, func(t *testing.T) {
			args := electionArgs
			if command != "manager" {
				args = strings.Replace(args, devController, "dev", 1)
			}
			a := startRuntime(t, binary, command, strings.Replace(args, " --leader-elect ", flags+" --leader-elect ", 1), false)
			switch command {
			case "manager":
				a.discover(discovery, groupDiscovery, people)
			case "operator":
				a.discover(discovery, greetingDiscovery, greetings)
				a.discover("/api/v1", coreDiscovery, greetings)
			case "rollout":
				a.discover("/apis/apps/v1", rolloutDiscovery, deploymentPath)
			case "assignments":
				a.discover(discovery, assignmentDiscovery, assignmentPath)
			}
			a.leaseGet().reject(404)
			create, owned := a.leaseWriteLabels("", "created", 15, 0, "", labels)
			// A successful response need not echo submitted labels.
			create.reply(exchange{status: 201, response: owned})
			pending := a.receive("GET", "initial root LIST")
			if pending.Method != "GET" || pending.URL.Path != a.root || pending.URL.Query().Get("watch") != "" {
				t.Fatalf("unexpected request after election: %s %s", pending.Method, pending.URL)
			}
			stopManager(a, syscall.SIGTERM, pending)
		})
	}
	for name, args := range map[string]string{
		"no-election":     devController + " --watch" + flags,
		"duplicate":       electionArgs + flags + flag + "team=other",
		"duplicate-empty": electionArgs + flags + flag + "example.org/empty=",
		"bare":            electionArgs + " --leader-election-label",
		"empty":           electionArgs + flag,
		"missing-equals":  electionArgs + flag + "team",
		"empty-key":       electionArgs + flag + "=value",
		"bad-prefix":      electionArgs + flag + "Example.org/team=value",
		"bad-key":         electionArgs + flag + "example.org/.team=value",
		"bad-value":       electionArgs + flag + "team=bad/",
		"too-long":        electionArgs + flag + "team=" + strings.Repeat("x", 64),
		"comparison":      electionArgs + flag + "team==red",
		"comma":           electionArgs + flag + "team=red,app=demo",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", args, false).finish(true) })
	}
}

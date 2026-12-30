package conformance

import (
	"strings"
	"syscall"
	"testing"
)

func TestManagerMatchEveryOwner(t *testing.T) {
	binary := clientBinary(t)
	const (
		every     = " --match-every-owner=dev-sync,apps/v1,Deployment"
		sets      = " --match-every-owner=dev-sync,apps/v1,ReplicaSet"
		direct    = ownedManager + every
		discovery = "/apis/lab.example/v1"
		apps      = "/apis/apps/v1"
		beta      = "lab.example/v1beta1"
	)
	alex, blair, cam := ownerRoot("alex"), ownerRoot("blair"), ownerRoot("cam")
	ordinary := func(o object) object {
		ref := controllerRef(o)
		delete(ref, "controller")
		return ref
	}
	passive := func(o object) object {
		ref := controllerRef(o)
		ref["controller"] = false
		return ref
	}
	dep := func(rv string, refs ...object) object { return ownedItem("Deployment", "web", rv, refs...) }
	setup := func(t *testing.T, flags string, roots ...object) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "manager", flags, false)
		a.discover(discovery, groupDiscovery, people)
		a.discover(apps, appsDiscovery, people)
		if strings.Contains(flags, ownsReplicaSet) {
			a.discover(apps, appsDiscovery, people)
		}
		if strings.Contains(flags, "--owner-version=") {
			a.discover("/apis/"+beta, strings.Replace(groupDiscovery, personVersion, beta, 1), people)
		}
		a.page("").ok(personList("roots", roots...))
		return a
	}
	for name, flags := range map[string]string{
		"direct":          direct,
		"shared":          devController + sharedFlags + every + " " + ownsDeployment,
		"explicit-source": devController + sharedFlags + every + " --owns-from=dev-sync,apps/v1,Deployment,dev",
	} {
		t.Run(name, func(t *testing.T) {
			a := setup(t, flags, alex, blair, cam)
			a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps"))
			w := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "deps"})
			s := w[deploymentPath]
			stale := controllerRef(cam)
			stale["uid"] = "old"
			incomplete := ordinary(cam)
			delete(incomplete, "kind")
			wrong := ordinary(cam)
			wrong["apiVersion"] = beta
			s.sendEvent("ADDED", dep("2", ordinary(alex), passive(blair), stale, incomplete, wrong))
			a.ownedRequests(nil, alex, blair)
			s.sendEvent("MODIFIED", dep("3", controllerRef(blair), ordinary(cam)))
			// The union of the old and new associations includes Blair once.
			a.ownedRequests(nil, alex, blair, cam)
			s.sendEvent("DELETED", dep("4"))
			a.ownedRequests(nil, blair, cam)
			close(s.done)
			next := a.ownedRequests(map[string]string{deploymentPath: "4"})[deploymentPath]
			stopManager(a, syscall.SIGTERM, w[people], next)
		})
	}
	t.Run("default-edge", func(t *testing.T) {
		a := setup(t, ownedManager, alex, blair)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps"))
		w := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "deps"})
		s := w[deploymentPath]
		s.sendEvent("ADDED", dep("2", ordinary(alex), controllerRef(blair)))
		a.get("blair").ok(blair)
		close(s.done)
		next := a.ownedRequests(map[string]string{deploymentPath: "2"})[deploymentPath]
		stopManager(a, syscall.SIGTERM, w[people], next)
	})
	t.Run("late-parent-and-relist", func(t *testing.T) {
		a := setup(t, direct+" --owner-version=dev-sync,lab.example/v1,Person,"+beta, alex, cam)
		ref := ordinary(blair)
		ref["apiVersion"] = beta
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps", dep("2", ref, passive(alex))))
		a.get("alex").ok(alex)
		w := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "deps"})
		w[people].sendEvent("ADDED", blair)
		a.get("blair").ok(blair)
		s := w[deploymentPath]
		s.sendEvent("ERROR", exchange{}.reject(410).response)
		close(s.done)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "fresh", dep("3", ordinary(cam))))
		resumed := a.ownedRequests(map[string]string{deploymentPath: "fresh"}, alex, blair, cam)
		stopManager(a, syscall.SIGTERM, w[people], resumed[deploymentPath])
	})
	t.Run("two-hop-dedup", func(t *testing.T) {
		a := setup(t, direct+sets+" "+ownsReplicaSet, alex, blair, cam)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps"))
		a.expect("GET", replicaSetPath, nil).ok(ownedList("ReplicaSet", "sets"))
		w := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "deps", replicaSetPath: "sets"})
		first, second := dep("2", ordinary(alex), passive(blair)), ownedItem("Deployment", "api", "3", ordinary(blair), controllerRef(cam))
		w[deploymentPath].sendEvent("ADDED", first)
		a.ownedRequests(nil, alex, blair)
		w[deploymentPath].sendEvent("ADDED", second)
		a.ownedRequests(nil, blair, cam)
		rs := w[replicaSetPath]
		rs.sendEvent("ADDED", ownedItem("ReplicaSet", "same", "4", ordinary(first), passive(second)))
		a.ownedRequests(nil, alex, blair, cam)
		close(rs.done)
		next := a.ownedRequests(map[string]string{replicaSetPath: "4"})[replicaSetPath]
		stopManager(a, syscall.SIGTERM, w[people], w[deploymentPath], next)
	})
	for name, flags := range map[string]string{
		"unknown":      ownedManager + strings.Replace(every, "dev-sync", "other", 1),
		"unknown-kind": ownedManager + sets,
		"root":         ownedManager + " --match-every-owner=dev-sync,lab.example/v1,Person",
		"mapped":       devController + informerFlags + mapDeployment + every,
		"duplicate":    direct + every,
		"short":        ownedManager + " --match-every-owner=dev-sync,apps/v1",
		"extra":        direct + ",extra",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", flags, false).finish(true) })
	}
}

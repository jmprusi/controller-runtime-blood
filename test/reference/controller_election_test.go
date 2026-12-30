package main

import "testing"

func TestControllerElectionGroups(t *testing.T) {
	m := Manager{
		controllers: []registration{{name: "standby"}, {name: "local", typedWorkers: 2}, {name: "cold"}, {name: "default"}},
		runnables:   []runnable{{name: "local", needsLeader: true}, {name: "unrelated", needsLeader: true}},
	}
	for name, mode := range map[string]ControllerElection{"standby": ControllerWarm, "local": ControllerAll, "cold": ControllerLeader} {
		if err := m.SetControllerElection(name, mode); err != nil {
			t.Fatal(err)
		}
	}
	if m.runnables[0].needsLeader || !m.runnables[1].needsLeader {
		t.Fatal("typed target did not inherit controller policy or changed unrelated task")
	}
	check := func(wantEarly, wantLate, wantWarm uint64) {
		t.Helper()
		early, late, warm := m.electionGroups()
		if early != wantEarly || late != wantLate || warm != wantWarm {
			t.Fatalf("groups %04b/%04b/%04b, want %04b/%04b/%04b", early, late, warm, wantEarly, wantLate, wantWarm)
		}
	}
	check(15, 0, 0)
	m.Election = &LeaderElection{}
	check(3, 12, 1)
	m.Election.Warmup = true
	check(11, 4, 9)
	for _, pair := range []string{"unknown,all", "local,warm", "default,never", "default,all,all", "nothing"} {
		if err := m.configureControllerElection([]string{pair}); err == nil {
			t.Errorf("accepted %q", pair)
		}
	}
	check(11, 4, 9)
}

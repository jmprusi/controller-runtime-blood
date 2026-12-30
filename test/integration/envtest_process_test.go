//go:build envtest

package integration

import (
	"bytes"
	"context"
	"os/exec"
	"sync"
	"syscall"
	"testing"
	"time"
)

// A control-plane test can run the exact same lifecycle against an upstream
// Go manager in-process or an isolated executable built by this project.
type operatorRun struct {
	done   chan struct{}
	signal func()
	kill   func()
	once   sync.Once
	err    error
	out    bytes.Buffer
}

func startOperator(t *testing.T, ctx context.Context, build func(context.Context) *exec.Cmd, upstream func(context.Context) error) *operatorRun {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	p := &operatorRun{done: make(chan struct{}), signal: cancel, kill: cancel}
	run := func() error { return upstream(ctx) }
	if upstream == nil {
		cmd := build(ctx)
		cmd.Stdout, cmd.Stderr = &p.out, &p.out
		if err := cmd.Start(); err != nil {
			cancel()
			t.Fatal(err)
		}
		p.signal = func() { _ = cmd.Process.Signal(syscall.SIGTERM) }
		run = cmd.Wait
	}
	// Tests may start a graceful shutdown, inspect it and then call stop to join.
	p.signal = sync.OnceFunc(p.signal)
	go func() { defer close(p.done); p.err = run() }()
	return p
}

func (p *operatorRun) stop(t *testing.T) {
	t.Helper()
	p.once.Do(func() {
		defer p.kill()
		p.signal()
		select {
		case <-p.done:
			if p.err != nil && !t.Failed() {
				t.Errorf("shutdown: %v %s", p.err, p.out.String())
			}
		case <-time.After(5 * time.Second):
			p.kill()
			select {
			case <-p.done:
				t.Errorf("shutdown timed out: %s", p.out.String())
			case <-time.After(2 * time.Second):
				t.Error("manager still running after cancellation")
			}
		}
	})
}

func awaitOperator(t *testing.T, p *operatorRun, phase string, ready func() (bool, string)) {
	t.Helper()
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-p.done:
			t.Fatalf("%s: stopped early: %v %s", phase, p.err, p.out.String())
		default:
		}
		ok, description := ready()
		if ok {
			return
		}
		select {
		case <-p.done:
			t.Fatalf("%s: stopped early: %v %s", phase, p.err, p.out.String())
		case <-timer.C:
			t.Fatalf("%s: no convergence: %s", phase, description)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

# Controller parity workflow

Use native Codex subagents for work that spans both controllers. The main
thread owns integration, build targets and docs. Keep work in this checkout
and preserve other contributors' changes.

1. The builder implements the reference behavior in `test/reference/` first.
2. The QA subagent owns `test/conformance/`. Specify observable Kubernetes HTTP
   behavior and run `make test-go`. Capture a passing baseline before porting.
3. The builder implements the same behavior in `pkg/`. Keep the reusable
   reconciliation loop separate from the sample policy. Use the local compiler
   in `.tools/blood/` and its `guide` and `show` commands.
4. QA runs the unchanged suite against both binaries. Never add per-language
   branches, skips or weaker assertions to make a port pass. Explain any
   contract correction and recheck Go first.
5. The main thread verifies `make test` and reports the scope and any gaps.

Run tests against local fixtures only. Do not use the user's cluster or
kubeconfig. Use one writer per file and give each subagent a bounded task.

If Make cannot bind the loopback test server in a restricted shell, use
the equivalent standalone commands where permitted. Run each separately
from the project root and report which checks ran.

```sh
go build -C test -o ../.build/reference ./reference
go test -C test -count=1 -exec "env CONTROLLER=$PWD/.build/reference" ./conformance
make test-unit
make controller-lab
go test -C test -count=1 -exec "env CONTROLLER=$PWD/.build/controller-lab" ./conformance
go test -C test -count=1 -tags=parity ./integration
```

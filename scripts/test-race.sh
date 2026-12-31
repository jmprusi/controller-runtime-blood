#!/bin/sh
# A command that exits with a race can otherwise satisfy an expected-error
# assertion. Check reports separately from both process exit statuses.
set -eu
cd "$(dirname "$0")/.."
mkdir -p .build
work=$(mktemp -d "$PWD/.build/race-check.XXXXXX")
trap 'rm -rf "$work"' EXIT
go build -C test -race -o "$work/reference" ./reference
go test -C test -count=1 -race ./reference

# Some cases deliberately supply an empty environment. Install GORACE in
# the child and use exec so shutdown signals still reach the tested host.
cat >"$work/controller" <<'SH'
#!/bin/sh
dir=${0%/*}
export GORACE="atexit_sleep_ms=0,log_path='$dir/report'"
exec "$dir/reference" "$@"
SH
chmod +x "$work/controller"
status=0
# Thousands of instrumented subprocesses can exceed the Go package default
# of ten minutes. Individual request and shutdown deadlines stay unchanged.
CONTROLLER="$work/controller" go test -C test -count=1 -race -timeout=30m "$@" ./conformance || status=$?
for file in "$work"/report.*; do
    [ -s "$file" ] || continue
    cat "$file" >&2
    status=1
done
exit "$status"

#!/bin/sh
# Exercise the exact SDK that will be shared. Isolate the compiler database
# and run without dependency fetching or access to the project workspace.
set -eu
cd "$(dirname "$0")/.."
root=$PWD
compiler="$root/.tools/blood/blood"
python3 scripts/release.py --check
mkdir -p .build
work=$(mktemp -d "$root/.build/package.XXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$work"
tar -xzf "$root/dist/controller-runtime-blood-sdk.tar.gz"
tar -xzf "$root/dist/controller-runtime-blood-source.tar.gz"
src="$work/controller-runtime-blood-source"
sdk="$work/controller-runtime-blood-sdk"
python3 "$root/scripts/check-docs.py" --workspace "$sdk"
# Check the archived source on its own. No git checkout, network or compilers
# are needed to reproduce the measurements in the tables and charts.
python3 "$src/scripts/check-docs.py"
python3 "$src/scripts/test-benchmarks.py"
for name in scripts/setup-blood.sh scripts/new-operator.sh scripts/test-package.sh; do
    test -x "$src/$name"
done
test -s "$src/examples/greeting/webhooks/server/.gitignore"
test -s "$src/examples/greeting/webhooks-mtls/client-auth/.gitignore"
for file in LICENSE THIRD_PARTY_NOTICES.md; do
    cmp "$root/$file" "$src/$file"
    cmp "$root/$file" "$sdk/$file"
done
test ! -e "$src/.tools"
test ! -e "$src/.build"
test -s "$src/test/go.mod"
test ! -e "$src/go.mod"
test ! -e "$sdk/go.mod"
test ! -e "$sdk/test"
test -z "$(find "$sdk" -name '*.go' -print)"
test -z "$(find "$src" -name '*.go' ! -path "$src/test/*" -print)"
test ! -e "$sdk/.tools"
grep -Fxq '/minimal' "$sdk/.gitignore"
grep -Fxq '*.key' "$sdk/.gitignore"
cmp "$src/scripts/blood-tls-client/client_issuer.blood" "$sdk/tls/client_issuer.blood"
for name in tls http yaml proto; do
    test -s "$sdk/$name/LICENSE"
done
for name in pkg pkg/ctrl pkg/envtest pkg/workqueue pkg/protobuf; do
    cmp "$src/$name/package.blood" "$sdk/$name/package.blood"
done
export BLOOD_OFFLINE=1 BLOOD_NO_VERDICT_CACHE=1

# Test the queue as a dependency in a workspace with no client, Kubernetes
# types, transport libraries or inherited declarations from the SDK.
mkdir "$work/solo"
cp -R "$sdk/pkg/workqueue" "$work/solo/workqueue"
cat > "$work/solo/workspace.blood" <<'WORKSPACE'
Workspace { members: ["workqueue"], toolchain: "0.0.25" }
WORKSPACE
cd "$work/solo/workqueue"
"$compiler" test --db "$work/queue.db"

cd "$sdk/app"
"$compiler" check --db "$work/isolated.db"
"$compiler" test --db "$work/isolated.db" \
    -k "minimal controller" -k "ctrl " -k "native fixture" -k "cache projection" \
    -k "protobuf" -k "concurrent typed workers" -k "concurrent typed priority" -k "typed result priority" -k "manager context" \
    -k "scheme" -k "managed client" -k "attached client" -k "fake strategic map delete" \
    -k "fake generated" -k "application metrics" -k "provided watch" \
    -k "provided logs" -k "snapshot queue" -k "cache defaults" -k "scoped cache" -k "static mapper" -k "reflector recovery" \
    -k "concurrent priority" -k "requeue priority" -k "request queue registration" -k "controller builder queue rollback" \
    -k "release on timeout" -k "fake election" -k "concurrent FIFO metrics" -k "concurrent priority metrics" -k "process metrics" \
    -k "secondary resync" -k "cache sync policy" -k "API warnings" -k "warning callback" -k "certwatcher" -k "metrics policy" \
    -k "admission target" -k "client field validation" -k "kubeconfig impersonation" \
    -k "admission constructor" -k "admission logs" -k "token review"
"$compiler" build --db "$work/isolated.db" -o "$work/minimal"
code=0
"$work/minimal" 2>"$work/usage" || code=$?
test "$code" -eq 2
grep -q 'usage: minimal' "$work/usage"
echo "Verified source tree and offline SDK"

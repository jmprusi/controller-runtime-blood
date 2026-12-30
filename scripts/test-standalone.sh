#!/bin/sh
# Exercise the same export operators can copy into their own projects.
set -eu
cd "$(dirname "$0")/.."
root=$PWD
mkdir -p .build
work=$(mktemp -d "$root/.build/consumer.XXXXXX")
trap 'rm -rf "$work"' EXIT
./scripts/new-operator.sh "$work/project"
if ./scripts/new-operator.sh "$work/project" 2>/dev/null; then
    echo "export overwrote an existing directory" >&2
    exit 1
fi
cd "$work/project"
python3 "$root/scripts/check-docs.py" --workspace "$work/project"
for file in deploy.yaml sample.yaml greeting.yaml kustomization.yaml \
            webhooks/kustomization.yaml webhooks/admission.yaml webhooks/versions.yaml \
            webhooks/server/kustomization.yaml webhooks/server/service.yaml webhooks/server/deployment.yaml \
            webhooks-mtls/kustomization.yaml webhooks-mtls/server/kustomization.yaml \
            webhooks-mtls/client-auth/kustomization.yaml webhooks-mtls/client-auth/.gitignore; do
    cmp "$root/examples/greeting/$file" "$file"
done
test ! -e webhooks-mtls/client-auth/client-ca.crt
test -s app/src/operator.blood
grep -Fq '(app/src/operator.blood)' README.md
for ignore in '*.key' '.blood/' '/greeting' '/generate' '/issue'; do
    grep -Fxq "$ignore" .gitignore
done
cmp "$root/LICENSE" LICENSE
cmp "$root/THIRD_PARTY_NOTICES.md" THIRD_PARTY_NOTICES.md
for pkg in ctrl workqueue envtest protobuf; do
    cmp "$root/pkg/$pkg/package.blood" "pkg/$pkg/package.blood"
done
for lib in tls http yaml proto; do
    test -s "$lib/LICENSE"
    test -s "$lib/package.blood"
done
cmp "$root/scripts/blood-tls-client/client_auth.blood" tls/client_auth.blood
cmp "$root/scripts/blood-tls-client/server_auth.blood" tls/server_auth.blood
cmp "$root/scripts/blood-tls-client/client_issuer.blood" tls/client_issuer.blood
cmp "$root/scripts/blood-tls-client/tls.patch" tls/client.patch
cd webhookcert
BLOOD_OFFLINE=1 "$root/.tools/blood/blood" build --db "$work/compiler.db" -o ../issue
test ! -e ../webhooks/server/issued
../issue greeting-webhook.greeting-lab.svc ../webhooks/server/issued
for part in ca.crt tls.crt tls.key; do
    test -s "../webhooks/server/issued/$part"
done
cd ../app
BLOOD_NO_VERDICT_CACHE=1 BLOOD_OFFLINE=1 "$root/.tools/blood/blood" test --db "$work/compiler.db" -k "offline Greeting"
BLOOD_OFFLINE=1 "$root/.tools/blood/blood" build --db "$work/compiler.db" -o "$root/.build/greeting-standalone"

#!/bin/sh
# Regenerate in a disposable, offline consumer project. The compiler must
# accept the output, including fields the bundled operator never reads.
set -eu
cd "$(dirname "$0")/.."
root=$PWD
work=$(mktemp -d "$root/.build/crdgen.XXXXXX")
trap 'rm -rf "$work"' EXIT
./scripts/new-operator.sh "$work/project"
compiler="$root/.tools/blood/blood"
export BLOOD_NO_VERDICT_CACHE=1 BLOOD_OFFLINE=1
cd "$work/project/crdgen"
"$compiler" build --db "$work/compiler.db" -o ../generate
cd ..
./generate greeting.yaml --package=greeting > regenerated.blood
cmp regenerated.blood app/src/greeting_v1.blood
./generate greeting.yaml --package=bloodclient --apply-configurations --fake-resource > generated-apply.blood
cmp generated-apply.blood "$root/test/bloodclient/src/greeting_generated.blood"
./generate "$root/cmd/crdgen/testdata/endpoint-pool.yaml" --package=bloodclient --apply-configurations --fake-resource > pool.blood
cmp pool.blood "$root/test/bloodclient/src/pool_generated.blood"
./generate "$root/cmd/crdgen/testdata/work-plan.yaml" --package=bloodclient --apply-configurations --fake-resource > plan.blood
cmp plan.blood "$root/test/bloodclient/src/plan_generated.blood"
schema="$root/cmd/crdgen/testdata/inventory.yaml"
./generate "$schema" --package=greeting --apply-configurations --fake-resource > app/src/inventory.blood
./generate "$schema" --package=greeting --prefix=Legacy --version=v1alpha1 > app/src/inventory_legacy.blood
cp "$root/cmd/crdgen/testdata/inventory_test.blood.in" app/src/inventory_test.blood
{
    cat deploy.yaml
    printf '\n---\n'
    cat "$schema"
    printf '\n---\n'
    cat greeting.yaml
} > bundle.yaml
./generate bundle.yaml --package=greeting --crd=greetings.lab.example > selected.blood
cmp selected.blood regenerated.blood
./generate bundle.yaml --crd=inventories.lab.example --package=greeting --prefix=Legacy --version=v1alpha1 > selected.blood
cmp selected.blood app/src/inventory_legacy.blood
{
    printf 'apiVersion: v1\nkind: List\nitems:\n'
    for def in greeting.yaml "$schema"; do
        printf '  -\n'
        sed 's/^/    /' "$def"
    done
} > list.yaml
./generate list.yaml --crd=inventories.lab.example --package=greeting --fake-resource --apply-configurations > selected.blood
cmp selected.blood app/src/inventory.blood
for flag in --package=bad-name --version=v6 --prefix=invalid --version= --package=other --crd= --crd=bad --crd=other.lab.example; do
    if "$root/.build/crdgen" "$schema" --package=greeting "$flag" >unexpected.blood 2>/dev/null; then
        echo "accepted invalid generator argument $flag" >&2
        exit 1
    fi
    test ! -s unexpected.blood
done
for flag in --apply-configurations --fake-resource; do
    if ./generate "$schema" --package=greeting "$flag" "$flag" >unexpected.blood 2>/dev/null; then
        echo "accepted duplicate generator argument $flag" >&2
        exit 1
    fi
    test ! -s unexpected.blood
done
for input in bundle.yaml list.yaml; do
    if ./generate "$input" --package=greeting >unexpected.blood 2>/dev/null; then
        echo "accepted ambiguous CRDs in $input" >&2
        exit 1
    fi
    test ! -s unexpected.blood
done
cd app
"$compiler" test --db "$work/compiler.db" -k "generated cluster binding"

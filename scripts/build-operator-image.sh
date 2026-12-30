#!/bin/sh
# Produce local, single-platform image archives without contacting a daemon.
# In an exported workspace set BLOOD to an absolute compiler path.
set -eu
cd "$(dirname "$0")/.."
root=$PWD
app=examples/greeting
license=.tools/tls-client-0.0.25/LICENSE
if [ -f app/package.blood ]; then
    app=app
    license=tls/LICENSE
fi
compiler=${BLOOD:-"$root/.tools/blood/blood"}
mkdir -p .build
work=$(mktemp -d "$root/.build/linux.XXXXXX")
trap 'rm -rf "$work"' EXIT
export BLOOD_OFFLINE=1
export ZIG_GLOBAL_CACHE_DIR=${ZIG_GLOBAL_CACHE_DIR:-"$root/.build/zig-global"}
export ZIG_LOCAL_CACHE_DIR=${ZIG_LOCAL_CACHE_DIR:-"$root/.build/zig-local"}
if [ "$#" -eq 0 ]; then set -- amd64 arm64; fi
for arch do
    case "$arch" in
        amd64) target=x86_64; cpu=x86_64_v3 ;;
        arm64) target=aarch64; cpu=baseline+v8_2a+dotprod+lse ;;
        *) echo "expected amd64 or arm64" >&2; exit 2 ;;
    esac
    ir="$work/$arch"
    (cd "$app" && "$compiler" build --target="$target-unknown-linux-musl" --emit=ir -o "$ir")
    # These are the CPU profiles in Blood 0.0.25's emitted manifest.
    # This package uses only Blood. Do not silently drop native sources.
    grep -qx "target: $target-unknown-linux-musl" "$ir/MANIFEST.txt"
    if grep -q '^native-src:' "$ir/MANIFEST.txt"; then
        echo "native sources require a different cross-link step" >&2
        exit 1
    fi
    zig cc -target "$target-linux-musl" -mcpu="$cpu" -O3 -Wno-override-module \
        -ffp-contract=off -fPIC -ffunction-sections -fdata-sections -static \
        -Wl,--gc-sections -s -o "$work/greeting" "$ir"/*.ll
    dest=".build/greeting-linux-$arch.tar"
    python3 scripts/operator-image.py "$arch" "$work/greeting" "$license" "$work/image.tar"
    mv "$work/image.tar" "$dest"
    printf '%s\n' "Built $dest"
done

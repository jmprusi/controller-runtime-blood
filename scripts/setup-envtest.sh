#!/bin/sh
# Optional real API-server tests. Hashes are the SHA-512 entries for v1.37.0
# in https://raw.githubusercontent.com/kubernetes-sigs/controller-tools/master/envtest-releases.yaml
set -eu
cd "$(dirname "$0")/.."
version=1.37.0
case "$(uname -sm)" in
  'Darwin arm64')
    host=darwin-arm64
    digest=fb38cfacdd71b5e97a4d4cceac861af5f55069cf783f0e49cf181bfc32eb3e557c2091a534dc5d38f1b92c5ba142bc1979f215a5385b3630ea6a661be6fa161b ;;
  'Linux x86_64')
    host=linux-amd64
    digest=1d1c453633b72c161a5d5a886cde7ac850be1a2ac796a9e1d4ffacacc64868295bdd2d57aa66cd0c158f5ce510f5dfe3fbc61ac21bd3dcfb875bd70658aa663a ;;
  'Linux aarch64')
    host=linux-arm64
    digest=ae6a670502988200b0131c943758cfd3d3a58cf4e6247ef7f0e6a6467f1cd9a333c802e86101f0446b1b92a0e327387224e1e44fe1a4693da0929c6e529cfe9a ;;
  *) echo "No pinned envtest archive for $(uname -sm)" >&2; exit 1 ;;
esac
target=".tools/envtest-$version"
if [ -x "$target/kube-apiserver" ] && [ -x "$target/etcd" ] && [ -x "$target/kubectl" ]; then exit 0; fi
mkdir -p .tools
tmp=$(mktemp -d .tools/download-envtest.XXXXXX)
trap 'rm -rf "$tmp"' EXIT
file="$tmp/assets.tar.gz"
if [ -n "${ENVTEST_ARCHIVE:-}" ]; then
  file=$ENVTEST_ARCHIVE
else
  curl -fLsS --retry 2 "https://github.com/kubernetes-sigs/controller-tools/releases/download/envtest-v$version/envtest-v$version-$host.tar.gz" -o "$file"
fi
if command -v sha512sum >/dev/null; then
  printf '%s  %s\n' "$digest" "$file" | sha512sum -c -
else
  printf '%s  %s\n' "$digest" "$file" | shasum -a 512 -c -
fi
tar -xzf "$file" -C "$tmp" controller-tools/envtest
if [ -d "$target" ]; then
  # Restore a missing binary in an existing install without nesting directories.
  for bin in kube-apiserver etcd kubectl; do
    if [ ! -e "$target/$bin" ]; then
      mv "$tmp/controller-tools/envtest/$bin" "$target/$bin"
    fi
    test -x "$target/$bin" || { echo "Not executable: $target/$bin" >&2; exit 1; }
  done
else
  mv "$tmp/controller-tools/envtest" "$target"
fi

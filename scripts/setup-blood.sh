#!/bin/sh
# Install a pinned compiler and its matching standard library only in this project.
set -eu
cd "$(dirname "$0")/.."
version=0.0.25
case "$(uname -sm)" in
  'Darwin arm64')
    host=macos-arm64
    digest=d480f13c805a11a829297fd5dcc9cb0cef71fbcbbacae87725dd3edaabdbe566 ;;
  'Linux x86_64')
    host=linux-x86_64
    digest=0c5e90877eda2a174500dbe02f37b35b0c5e771a7e60919b3eb42cb517fd7e84 ;;
  'Linux aarch64')
    host=linux-arm64
    digest=68a0dd09f4386ee8a39c4120857e015fc94afa1830ca98341bb7a0fb294b2249 ;;
  *) echo "No pinned Blood archive for $(uname -sm)" >&2; exit 1 ;;
esac
if [ -e .tools/blood ]; then
  .tools/blood/blood --version | grep -F "blood $version "
  exit
fi
mkdir -p .tools
tmp=$(mktemp -d .tools/download.XXXXXX)
trap 'rm -rf "$tmp"' EXIT
file="blood-$version-$host.tar.gz"
if [ -n "${BLOOD_COMPILER_ARCHIVE:-}" ]; then
  file=$BLOOD_COMPILER_ARCHIVE
else
  curl -fLsS --retry 2 "https://github.com/anomalyco/blood/releases/download/v$version/$file" -o "$tmp/$file"
  file="$tmp/$file"
fi
if command -v sha256sum >/dev/null; then
  printf '%s  %s\n' "$digest" "$file" | sha256sum -c -
else
  printf '%s  %s\n' "$digest" "$file" | shasum -a 256 -c -
fi
mkdir "$tmp/verified"
tar -xzf "$file" -C "$tmp/verified" blood std-store
"$tmp/verified/blood" --version
mv "$tmp/verified" .tools/blood

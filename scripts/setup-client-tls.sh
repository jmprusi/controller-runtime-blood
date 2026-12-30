#!/bin/sh
# Use a private working copy so the pinned, checksum-verified upstream
# package is always available to reproduce the extension from scratch.
set -eu
cd "$(dirname "$0")/.."
version=0.0.25
source_dir=".tools/tls-$version"
dest=".tools/tls-client-$version"
ext="scripts/blood-tls-client"
if [ -f "$dest/package.blood" ] &&
   cmp -s "$ext/tls.patch" "$dest/client.patch" &&
   cmp -s "$ext/server_auth.blood" "$dest/server_auth.blood" &&
   cmp -s "$ext/client_issuer.blood" "$dest/client_issuer.blood" &&
   cmp -s "$ext/client_auth.blood" "$dest/client_auth.blood"; then
  exit 0
fi
if [ ! -f "$source_dir/package.blood" ] || [ ! -f "$source_dir/LICENSE" ]; then
  echo "Missing base TLS package. Run scripts/setup-packages.sh first." >&2
  exit 1
fi
tmp=$(mktemp -d .tools/tls-extension.XXXXXX)
trap 'rm -rf "$tmp"' EXIT
cp -R "$source_dir" "$tmp/tls"
# Refuse context mismatches and never interactively try to reverse a patch.
patch -f -F 0 -s -d "$tmp/tls" -p1 < "$ext/tls.patch"
cp "$ext/client_auth.blood" "$ext/server_auth.blood" "$ext/client_issuer.blood" "$tmp/tls/"
cp "$ext/tls.patch" "$tmp/tls/client.patch"
if [ -e "$dest" ]; then
  # Only refresh this script's generated copy.
  if [ ! -f "$dest/client.patch" ] || [ -L "$dest" ]; then
    echo "Unexpected TLS directory: $dest" >&2
    exit 1
  fi
  mv "$dest" "$tmp/old"
fi
if ! mv "$tmp/tls" "$dest"; then
  if [ -d "$tmp/old" ]; then mv "$tmp/old" "$dest"; fi
  exit 1
fi

#!/bin/sh
# Install the native TLS, HTTP, YAML and protobuf libraries from one matching Blood release.
set -eu
cd "$(dirname "$0")/.."
version=0.0.25
digest=26bbe6ab2fc277aca02817b9020e592d89e1af0b32552dfbc6a0aa7e460205ca
tls=".tools/tls-$version"
yaml=".tools/yaml-$version"
http=".tools/http-$version"
proto=".tools/proto-$version"
if [ -f "$tls/package.blood" ] && [ -f "$yaml/package.blood" ] &&
   [ -f "$http/package.blood" ] && [ -f "$proto/package.blood" ]; then exit 0; fi
mkdir -p .tools
tmp=$(mktemp -d .tools/download-packages.XXXXXX)
trap 'rm -rf "$tmp"' EXIT
file="$tmp/blood.tar.gz"
if [ -n "${BLOOD_SOURCE_ARCHIVE:-}" ]; then
  file=$BLOOD_SOURCE_ARCHIVE
elif [ -f ".build/blood-source-v$version.tar.gz" ]; then
  file=".build/blood-source-v$version.tar.gz"
else
  curl -fLsS --retry 2 "https://codeload.github.com/anomalyco/blood/tar.gz/refs/tags/v$version" -o "$file"
fi
if command -v sha256sum >/dev/null; then
  printf '%s  %s\n' "$digest" "$file" | sha256sum -c -
else
  printf '%s  %s\n' "$digest" "$file" | shasum -a 256 -c -
fi
src="blood-$version"
tar -xzf "$file" -C "$tmp" "$src/pkg/tls" "$src/pkg/http" "$src/pkg/yaml" "$src/pkg/proto" "$src/LICENSE"
# The release manifest uses paths and test packages from the compiler
# workspace. Keep library sources unchanged and omit upstream tests, tls.io and the schema generator.
mv "$tmp/$src/pkg/tls/io" "$tmp/unused-io"
mv "$tmp/$src/pkg/proto/gen" "$tmp/unused-gen"
for name in tls yaml proto; do
  target=".tools/$name-$version"
  if [ -f "$target/package.blood" ]; then continue; fi
  lib="$tmp/$src/pkg/$name"
  cp "$tmp/$src/LICENSE" "$lib/"
  find "$lib" -name '*_tests.blood' -delete
  caps='[]'
  if [ "$name" = tls ]; then caps='[.Fs]'; fi
  printf 'Package { name: "%s", caps: %s }\n' "$name" "$caps" > "$lib/package.blood"
  mv "$lib" "$target"
done
if [ ! -f "$http/package.blood" ]; then
  # Only the sans-I/O HTTP/2 codec and the parsing helpers it depends on.
  # Network, process and scheduler capabilities stay out of this package.
  source_dir="$tmp/$src/pkg/http"
  codec="$tmp/http"
  mkdir "$codec"
  for module in http.blood client/client.blood h1/chunked.blood \
                h2/fields.blood h2/h2.blood h2/hpack.blood h2/recv.blood h2/send.blood; do
    cp "$source_dir/$module" "$codec/"
  done
  # In this pinned release four pure definitions live beside socket code.
  # Take those definitions verbatim, failing setup if any is missing.
  {
    printf 'namespace http\n'
    grep '^priv const FETCH_MAX_INTERIM:' "$source_dir/h1/fetch.blood"
    grep '^priv fn no_length(' "$source_dir/h1/response.blood"
    grep '^priv fn has_representation(' "$source_dir/h1/response.blood"
    grep '^@inline priv fn sat_add_u64(' "$source_dir/h1/conn.blood"
  } > "$codec/base.blood"
  cp "$tmp/$src/LICENSE" "$codec/"
  printf 'Package { name: "http", caps: [] }\n' > "$codec/package.blood"
  mv "$codec" "$http"
fi

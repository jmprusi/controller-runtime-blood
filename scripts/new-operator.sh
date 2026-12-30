#!/bin/sh
# Copy a self-contained, editable Blood workspace. Keep the application
# separate from its dependencies and require a new destination.
set -eu
if [ "$#" -ne 1 ] || [ -z "$1" ]; then
    echo "usage: $0 NEW_DIRECTORY" >&2
    exit 2
fi
root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
case "$1" in
    /*) target=$1 ;;
    *) target=$PWD/$1 ;;
esac
tls="$root/.tools/tls-client-0.0.25"
yaml="$root/.tools/yaml-0.0.25"
http="$root/.tools/http-0.0.25"
proto="$root/.tools/proto-0.0.25"
if [ ! -f "$tls/package.blood" ] || [ ! -f "$tls/LICENSE" ] ||
   ! cmp -s "$root/scripts/blood-tls-client/tls.patch" "$tls/client.patch" ||
   ! cmp -s "$root/scripts/blood-tls-client/client_auth.blood" "$tls/client_auth.blood" ||
   ! cmp -s "$root/scripts/blood-tls-client/client_issuer.blood" "$tls/client_issuer.blood" ||
   ! cmp -s "$root/scripts/blood-tls-client/server_auth.blood" "$tls/server_auth.blood" ||
   [ ! -f "$http/package.blood" ] || [ ! -f "$http/LICENSE" ] ||
   [ ! -f "$proto/package.blood" ] || [ ! -f "$proto/LICENSE" ] || \
   [ ! -f "$yaml/package.blood" ] || [ ! -f "$yaml/LICENSE" ]; then
    echo "Run 'make setup-blood' in $root first" >&2
    exit 1
fi
# mkdir fails on existing files, symlinks or directories. Do not write
# through a supplied path into someone else's existing source tree.
mkdir "$target"
mkdir "$target/app" "$target/pkg" "$target/crdgen" "$target/webhookcert" "$target/scripts"
mkdir "$target/webhooks" "$target/webhooks/server"
mkdir "$target/webhooks-mtls" "$target/webhooks-mtls/server" "$target/webhooks-mtls/client-auth"
cp "$root/scripts/build-operator-image.sh" "$root/scripts/operator-image.py" "$target/scripts/"
cp "$root/examples/greeting/deploy.yaml" "$root/examples/greeting/sample.yaml" "$root/examples/greeting/kustomization.yaml" "$target/"
# Only copy the checked-in templates. Never export test keys or a local issuer.
hooks="$root/examples/greeting/webhooks"
cp "$hooks/kustomization.yaml" "$hooks/admission.yaml" "$hooks/versions.yaml" "$target/webhooks/"
cp "$hooks/server/kustomization.yaml" "$hooks/server/deployment.yaml" "$hooks/server/service.yaml" \
    "$hooks/server/.gitignore" "$target/webhooks/server/"
mtls="$root/examples/greeting/webhooks-mtls"
cp "$mtls/kustomization.yaml" "$target/webhooks-mtls/"
cp "$mtls/server/kustomization.yaml" "$target/webhooks-mtls/server/"
cp "$mtls/client-auth/kustomization.yaml" "$mtls/client-auth/.gitignore" "$target/webhooks-mtls/client-auth/"
cp -R "$root/cmd/crdgen/src" "$root/cmd/crdgen/package.blood" "$target/crdgen/"
cp -R "$root/cmd/webhookcert/src" "$root/cmd/webhookcert/package.blood" "$target/webhookcert/"
cp -R "$root/examples/greeting/src" "$root/examples/greeting/package.blood" "$target/app/"
cp -R "$root/pkg/." "$target/pkg/"
cp -R "$tls" "$target/tls"
cp -R "$http" "$target/http"
cp -R "$yaml" "$target/yaml"
cp -R "$proto" "$target/proto"
# The application sits one level below the exported workspace root.
sed 's|(src/operator.blood)|(app/src/operator.blood)|g' "$root/examples/greeting/README.md" > "$target/README.md"
cp "$root/.gitignore" "$target/.gitignore"
cat >> "$target/.gitignore" <<'OUTPUTS'

# Local example binaries and CRD comparison output
/greeting
/generate
/generated.blood
/issue
OUTPUTS
cp "$root/LICENSE" "$root/THIRD_PARTY_NOTICES.md" "$target/"
if [ -f "$root/NOTICE" ]; then cp "$root/NOTICE" "$target/"; fi
cp "$root/examples/greeting/greeting.yaml" "$target/greeting.yaml"
cat > "$target/workspace.blood" <<'WORKSPACE'
Workspace { members: ["app", "pkg", "pkg/ctrl", "pkg/workqueue", "pkg/envtest", "pkg/protobuf", "crdgen", "webhookcert", "tls", "http", "yaml", "proto"], toolchain: "0.0.25" }
WORKSPACE
printf '%s\n' "Created Blood workspace in $target"

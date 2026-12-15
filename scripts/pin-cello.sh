#!/usr/bin/env bash
# Pins the cello version the SDK is tested against: writes cello.version and refreshes the files
# that tests read from the cello repository (the Pipeline CRD that scripts/crd-test.sh validates
# against) the two OpenAPI documents that the contract test compares the client with, and the Postgres
# manifests and roles that scripts/e2e.sh installs the test cluster from. The
# checkout must be at the tag, so the pin always names exactly the code whose files get copied.
# This script is the only writer of test/crd/testdata/, test/contract/testdata/ and test/e2e/cello/.
# With --check it only verifies that the checkout is at the tag, which is what conformance.sh
# does before it builds cello from a local checkout.
# Usage: scripts/pin-cello.sh [--check] <tag> <cello checkout>
set -euo pipefail

check_only=false
if [ "${1:-}" = "--check" ]; then
  check_only=true
  shift
fi
if [ "$#" -ne 2 ]; then
  echo "usage: scripts/pin-cello.sh [--check] <tag> <cello checkout>" >&2
  exit 2
fi
tag=$1
src=$2
root=$(cd "$(dirname "$0")/.." && pwd)

if [[ "$tag" =~ ^sha-([0-9a-f]{7})$ ]]; then
  want=${BASH_REMATCH[1]}
  have=$(git -C "$src" rev-parse --short=7 HEAD)
  if [ "$have" != "$want" ]; then
    echo "pin-cello: checkout $src is at $have, not $want" >&2
    exit 1
  fi
elif [[ "$tag" =~ ^v?[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
  want=${tag#v}
  have=$(git -C "$src" describe --tags --exact-match 2>/dev/null || true)
  have=${have#v}
  if [ "$have" != "$want" ]; then
    echo "pin-cello: checkout $src is at tag '${have:-none}', not $tag" >&2
    exit 1
  fi
else
  echo "pin-cello: tag must be sha-<7 hex digits> or a semver, got '$tag'" >&2
  exit 2
fi

if $check_only; then
  exit 0
fi

crd="$src/deploy/k8s/crds/cello.dev_pipelines.yaml"
if [ ! -f "$crd" ]; then
  echo "pin-cello: $crd does not exist; is $src a cello checkout?" >&2
  exit 1
fi

contract=(orchestrator-v1.openapi.yaml worker-v1.openapi.yaml)
for f in "${contract[@]}"; do
  if [ ! -f "$src/docs/protocol/$f" ]; then
    echo "pin-cello: $src/docs/protocol/$f does not exist; is $src a cello checkout?" >&2
    exit 1
  fi
done

# The files of cello's own kind scripts that scripts/e2e.sh installs the cluster from.
e2e_files=(
  deploy/k8s/postgres/kustomization.yaml
  deploy/k8s/postgres/secret.yaml
  deploy/k8s/postgres/service.yaml
  deploy/k8s/postgres/statefulset.yaml
  docs/postgres-roles.sql
  deploy/k8s/chart-test/roles.sql
  deploy/k8s/chart-test/secrets.yaml
)
for f in "${e2e_files[@]}"; do
  if [ ! -f "$src/$f" ]; then
    echo "pin-cello: $src/$f does not exist; is $src a cello checkout?" >&2
    exit 1
  fi
done

printf '%s\n' "${tag#v}" > "$root/cello.version"
mkdir -p "$root/test/crd/testdata" "$root/test/contract/testdata"
cp "$crd" "$root/test/crd/testdata/cello.dev_pipelines.yaml"
for f in "${contract[@]}"; do
  cp "$src/docs/protocol/$f" "$root/test/contract/testdata/$f"
done
rm -rf "$root/test/e2e/cello"
for f in "${e2e_files[@]}"; do
  mkdir -p "$root/test/e2e/cello/$(dirname "$f")"
  cp "$src/$f" "$root/test/e2e/cello/$f"
done
echo "pinned cello ${tag#v}"

#!/usr/bin/env bash
# Validates the manifests the SDK generates against the pinned Pipeline CRD (cello.version) with a
# real Kubernetes API server: a kind cluster and `kubectl apply --dry-run=server --validate=strict`.
# The cluster is deleted afterwards unless KEEP_CLUSTER=1.
set -euo pipefail

cd "$(dirname "$0")/.."

cluster=cello-sdk-rs-crd
context=kind-$cluster
out=.build/crd/manifests

if kind get clusters 2>/dev/null | grep -qx "$cluster"; then
  echo "crd-test: using the existing kind cluster $cluster"
else
  kind create cluster --name "$cluster" --wait 120s
fi
cleanup() {
  if [ "${KEEP_CLUSTER:-}" != "1" ]; then
    kind delete cluster --name "$cluster"
  fi
}
trap cleanup EXIT

kubectl --context "$context" apply -f test/crd/testdata/cello.dev_pipelines.yaml
kubectl --context "$context" wait --for condition=established crd/pipelines.cello.dev --timeout=60s
# A server-side dry run of a namespaced object needs its namespace.
kubectl --context "$context" create namespace examples --dry-run=client -o yaml | kubectl --context "$context" apply -f -

rm -rf "$out"
cargo run -q -p crd-fixtures -- -o "$out"

count=0
for manifest in "$out"/*.yaml; do
  echo "crd-test: $manifest"
  kubectl --context "$context" apply --dry-run=server --validate=strict -f "$manifest"
  count=$((count + 1))
done
echo "crd-test: ok: $count manifests"

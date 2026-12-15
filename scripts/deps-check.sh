#!/usr/bin/env bash
# Fails when cello-sdk has a direct normal dependency that is not in scripts/deps-allowlist.txt.
set -euo pipefail
cd "$(dirname "$0")/.."

allowlist=scripts/deps-allowlist.txt
meta=$(cargo metadata --format-version 1 --all-features)

status=0
while IFS= read -r dep; do
  [ -n "$dep" ] || continue
  entry=$(grep -E "^${dep}(:[A-Za-z0-9_-]+)?\$" "$allowlist" | head -n1 || true)
  if [ -z "$entry" ]; then
    echo "deps-check: cello-sdk depends on ${dep}, which is not in ${allowlist} (add an ADR in docs/adr/)" >&2
    status=1
    continue
  fi
  feature=${entry#*:}
  [ "$feature" != "$entry" ] || continue
  optional=$(jq -r --arg d "$dep" '.packages[] | select(.name=="cello-sdk") | .dependencies[] | select(.name==$d and .kind==null) | .optional' <<<"$meta" | head -n1)
  gated=$(jq -r --arg f "$feature" --arg d "dep:$dep" '.packages[] | select(.name=="cello-sdk") | .features[$f] // [] | index($d) != null' <<<"$meta")
  if [ "$optional" != "true" ] || [ "$gated" != "true" ]; then
    echo "deps-check: cello-sdk must depend on ${dep} only through the optional cargo feature ${feature} (dep:${dep})" >&2
    status=1
  fi
done < <(jq -r '.packages[] | select(.name=="cello-sdk") | .dependencies[] | select(.kind==null) | .name' <<<"$meta" | sort -u)

exit "$status"

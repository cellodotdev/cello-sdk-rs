#!/usr/bin/env bash
# Checks that a tag of this repository works as a git dependency: creates a crate in a temporary
# directory that depends on the tag and builds the code of examples/hello against it.
#   scripts/consumer-test.sh v0.2.0
# An argument that is not a version tag is taken as a branch, to try the script before tagging.
set -euo pipefail
cd "$(dirname "$0")/.."

tag="${1:-}"
if [ -z "$tag" ]; then
  echo "usage: scripts/consumer-test.sh <tag>" >&2
  exit 2
fi

case "$tag" in
  v[0-9]*) ref="tag = \"$tag\"" ;;
  *) ref="branch = \"$tag\"" ;;
esac

dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
mkdir -p "$dir/src" "$dir/.cargo"

cat >"$dir/Cargo.toml" <<TOML
[package]
name = "consumer-test"
version = "0.0.0"
edition = "2024"
publish = false

[dependencies]
cello-sdk = { git = "https://github.com/cellodotdev/cello-sdk-rs", $ref }
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
TOML
# cargo's own git client does not use the credential helper of the user; the git CLI does.
cat >"$dir/.cargo/config.toml" <<'TOML'
[net]
git-fetch-with-cli = true
TOML
cp examples/hello/src/main.rs "$dir/src/main.rs"

# The repository's toolchain file does not apply in the temporary directory: use the pinned one.
toolchain=$(sed -n 's/^channel *= *"\(.*\)"/\1/p' rust-toolchain.toml)
(cd "$dir" && RUSTUP_TOOLCHAIN="${toolchain:-stable}" cargo build)
echo "consumer-test: ok: $tag builds as a git dependency"

#!/usr/bin/env bash
# Fails when a library or simulation crate skips a field when it serializes.
#
# The stores and the wire of paros encode with postcard, a format that does not
# describe itself: a decoder reads the fields in order and cannot tell that one
# is missing. A field with `skip_serializing_if` is not written when its test
# holds, so the decoder reads the next bytes as that field and the record does
# not decode ("Hit the end of buffer"). `serde(default)` alone is harmless. The
# website steps of paros-wasm are JSON and are not checked.
set -euo pipefail
cd "$(dirname "$0")/.."

roots=(crates/lib crates/sim)
if [[ "${1:-}" == "--self-test" ]]; then
  dir=$(mktemp -d)
  trap 'rm -rf "$dir"' EXIT
  mkdir -p "$dir/crates/lib/x/src"
  printf '#[serde(skip_serializing_if = "Vec::is_empty")]\n' >"$dir/crates/lib/x/src/a.rs"
  if (cd "$dir" && grep -rqn --include='*.rs' 'skip_serializing_if' crates/lib); then
    exit 0
  fi
  echo "self-test: the check does not find a planted skip_serializing_if" >&2
  exit 1
fi

if hits=$(grep -rn --include='*.rs' 'skip_serializing_if' "${roots[@]}"); then
  echo "a field is skipped when it serializes; postcard cannot decode the record:" >&2
  echo "$hits" >&2
  exit 1
fi

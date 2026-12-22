#!/usr/bin/env bash
# Fails when a library or simulation crate skips a field when it serializes.
#
# The stores and the wire of paros encode with postcard, a format that does not
# describe itself: a decoder reads the fields in order and cannot tell that one
# is missing. A field with `skip_serializing_if` is not written when its test
# holds, so the decoder reads the next bytes as that field and the record does
# not decode ("Hit the end of buffer"). The website steps of paros-wasm are JSON
# and are not checked.
#
# Usage: check-serde-shape.sh [--self-test] [root]
set -euo pipefail

check() {
  local root=$1 hits
  if hits=$(cd "$root" && grep -rn --include='*.rs' 'skip_serializing_if' crates/lib crates/sim 2>/dev/null); then
    echo "a field is skipped when it serializes; postcard cannot decode the record:" >&2
    echo "$hits" >&2
    return 1
  fi
}

if [[ "${1:-}" == "--self-test" ]]; then
  dir=$(mktemp -d)
  trap 'rm -rf "$dir"' EXIT
  mkdir -p "$dir/crates/lib/x/src" "$dir/crates/sim"
  printf 'struct A;\n' >"$dir/crates/lib/x/src/a.rs"
  check "$dir" || { echo "self-test: a clean tree fails" >&2; exit 1; }
  printf '#[serde(skip_serializing_if = "Vec::is_empty")]\n' >>"$dir/crates/lib/x/src/a.rs"
  if check "$dir" 2>/dev/null; then
    echo "self-test: the check does not find a planted skip_serializing_if" >&2
    exit 1
  fi
  exit 0
fi

check "${1:-$(dirname "$0")/..}"

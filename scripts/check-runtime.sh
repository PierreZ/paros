#!/usr/bin/env bash
# Fails when the build of parosd has a runtime of tokio (#2142 (parosd on compio)).
#
# parosd runs on compio. The tokio crate stays in its build for the `select!`
# macro of moonpool-core, with none of the features that run something. A line
# of a Cargo.toml that takes the default features of moonpool-core turns them on.
set -euo pipefail
cd "$(dirname "$0")/.."

tree=$(cargo tree -q -p parosd -e normal,features --prefix none)
grep -q '^compio-runtime v' <<<"$tree" || {
  echo "check-runtime: parosd is not built on compio" >&2
  exit 1
}
# grep ends with 1 when it finds nothing, and with 2 when it cannot look.
code=0
found=$(grep -E '^(moonpool-core feature "tokio-providers"|tokio feature "(rt|net|fs|time|signal|full)|mio v)' <<<"$tree") || code=$?
[ "$code" -ne 1 ] || exit 0
[ "$code" -eq 0 ] || exit "$code"
echo "check-runtime: the build of parosd has these parts of tokio:" >&2
sort -u <<<"$found" >&2
echo "\`cargo tree -p parosd -e normal,features -i tokio' says which crate asks for them" >&2
exit 1

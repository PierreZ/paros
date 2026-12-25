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
found=$(grep -E '^(moonpool-core feature "tokio-providers"|tokio feature "(rt|net|fs|time|signal|full)|mio v)' <<<"$tree" | sort -u) || exit 0
echo "check-runtime: the build of parosd has these parts of tokio:" >&2
echo "$found" >&2
echo "\`cargo tree -p parosd -e normal,features -i tokio' says which crate asks for them" >&2
exit 1

#!/usr/bin/env bash
# Fails when docs/demo.md shows a parosctl command that scripts/demo-cell.sh
# does not run. So CI runs what the page tells a person to type.
# It compares the commands only: not what they print, their order, or the
# lines of the page that start and kill the machines.
#
#   scripts/check-demo.sh [--self-test]
set -euo pipefail
cd "$(dirname "$0")/.."

# missing PAGE SCRIPT: prints each parosctl command of the sh blocks of PAGE
# that no line of SCRIPT runs.
missing() {
  local command runs line found
  runs=$(sed 's/\(^\| \)#.*//' "$2")
  while IFS= read -r command; do
    found=
    while IFS= read -r line; do
      [[ "$line " =~ (^|[^[:alnum:]])"$command"[^[:alnum:]/-] ]] && found=1
    done <<<"$runs"
    [ -n "$found" ] || echo "$command"
  done < <(awk '/^```/ { inside = ($0 == "```sh"); next }
    inside && /^ *parosctl / { sub(/^ */, ""); sub(/ +#.*/, ""); print }' "$1")
}

if [ "${1:-}" = --self-test ]; then
  page=$(mktemp) script=$(mktemp)
  trap 'rm -f "$page" "$script"' EXIT
  printf '%s\n' '```sh' 'parosctl init   # five lines' 'parosctl list a' '  parosctl read a/b' \
    'parosctl status' '```' 'parosctl text' '```' 'parosctl output' '```' >"$page"
  printf '%s\n' 'x=$(parosctl init) || y' '# parosctl list a' 'parosctl read a/bc' ': # parosctl status' >"$script"
  found=$(missing "$page" "$script")
  [ "$found" = $'parosctl list a\nparosctl read a/b\nparosctl status' ] ||
    { echo "self-test: the check found: $found" >&2; exit 1; }
  echo "self-test: the check finds a command that the script does not run"
  exit 0
fi

found=$(missing docs/demo.md scripts/demo-cell.sh)
if [ -n "$found" ]; then
  echo "docs/demo.md shows these commands, and scripts/demo-cell.sh does not run them:" >&2
  echo "$found" >&2
  exit 1
fi

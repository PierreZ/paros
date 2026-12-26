#!/usr/bin/env bash
# Fails when docs/demo.md shows a parosctl command that scripts/demo-cell.sh or
# scripts/demo-compose.sh does not run, with the steps that they share. So CI runs
# what the page tells a person to type, on processes.
# It compares the commands only: not what they print, their order, or the
# lines of the page that start and kill the machines.
#
#   scripts/check-demo.sh [--self-test]
set -euo pipefail
cd "$(dirname "$0")/.."

# missing PAGE SCRIPT..: prints each parosctl command of the sh blocks of PAGE
# that no line of a SCRIPT runs.
missing() {
  local page=$1 command runs line found
  shift
  runs=$(sed 's/\(^\| \)#.*//' "$@")
  while IFS= read -r command; do
    found=
    while IFS= read -r line; do
      [[ "$line " =~ (^|[^[:alnum:]])"$command"[^[:alnum:]/-] ]] && found=1
    done <<<"$runs"
    [ -n "$found" ] || echo "$command"
  done < <(awk '/^```/ { inside = ($0 == "```sh"); next }
    inside && /^ *parosctl / { sub(/^ */, ""); sub(/ +#.*/, ""); print }' "$page")
}

# uncalled STEPS SCRIPT: prints each function step_* of STEPS that no line of
# SCRIPT calls.
uncalled() {
  local step calls
  calls=$(sed 's/\(^\| \)#.*//' "$2")
  while IFS= read -r step; do
    grep -qE "(^|[ ;|&])$step( |;|\$)" <<<"$calls" || echo "$step"
  done < <(sed -n 's/^\(step_[a-z_]*\)() {$/\1/p' "$1")
}

if [ "${1:-}" = --self-test ]; then
  page=$(mktemp) script=$(mktemp)
  trap 'rm -f "$page" "$script"' EXIT
  printf '%s\n' '```sh' 'parosctl cell init   # five lines' 'parosctl journal list a' '  parosctl journal read a/b' \
    'parosctl status' '```' 'parosctl text' '```' 'parosctl output' '```' >"$page"
  printf '%s\n' 'x=$(parosctl cell init) || y' '# parosctl journal list a' 'parosctl journal read a/bc' ': # parosctl status' >"$script"
  found=$(missing "$page" "$script")
  [ "$found" = $'parosctl journal list a\nparosctl journal read a/b\nparosctl status' ] ||
    { echo "self-test: the check found: $found" >&2; exit 1; }
  printf '%s\n' 'step_a() {' '  parosctl cell init' '}' 'step_b() {' '}' 'step_c() {' '}' 'step_d() {' '}' >"$page"
  printf '%s\n' 'step_a' '# step_b' 'step_cc' '[ x ] || step_d' >"$script"
  found=$(uncalled "$page" "$script")
  [ "$found" = $'step_b\nstep_c' ] ||
    { echo "self-test: the check found these steps: $found" >&2; exit 1; }
  echo "self-test: the check finds a command that no script runs, and a step that a script does not call"
  exit 0
fi

steps=scripts/lib/demo-steps.sh
for script in scripts/demo-cell.sh scripts/demo-compose.sh; do
  found=$(uncalled "$steps" "$script")
  [ -z "$found" ] || { echo "$script does not call these steps of $steps: $found" >&2; exit 1; }
  found=$(missing docs/demo.md "$script" "$steps")
  [ -n "$found" ] || continue
  echo "docs/demo.md shows these commands, and $script does not run them:" >&2
  echo "$found" >&2
  exit 1
done

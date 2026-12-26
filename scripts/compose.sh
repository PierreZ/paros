#!/usr/bin/env bash
# The cell of compose.yaml: five parosd, each in its own container. nix builds
# the image from this checkout. docs/demo.md is a tour.
#
#   nix run .#compose            build the image, start the cell, open a shell
#   nix run .#compose -- up      the same with no shell
#   nix run .#compose -- wipe N  give machine N (1 to 5) an empty disk, when the
#                                cell is Healthy, or with --force after N
#
# `docker compose', in the checkout, does everything else.
set -euo pipefail
cd "$(dirname "$0")/.."
self=scripts/compose.sh

fail() {
  echo "compose: $*" >&2
  exit 1
}

up() {
  local image error
  error=$(docker info 2>&1 >/dev/null) || fail "Docker does not answer: ${error##*$'\n'}
\`nix run .#cell' runs a cell with no Docker"
  [ "$(uname -s)" = Linux ] || fail "nix builds the image on Linux only. \`nix run .#cell' runs a cell with no Docker"
  echo "Building the image"
  image=$(nix build .#image --no-link --print-out-paths) || {
    # nix reads the files that git knows, and no other.
    git ls-files --others --exclude-standard -- '*.rs' '*.toml' |
      sed 's/^/compose: nix does not see this file before `git add'"'"': /' >&2 || true
    fail "the image does not build"
  }
  "$image" 2>/dev/null | docker load
  # A machine whose image changed starts again, on the same disk.
  docker compose up --detach || fail "not every container started (see above)"
  echo "Waiting for the cell"
  for _ in $(seq 60); do
    ! available || return 0
    # A cell of five can work with one or two machines down, and not with three.
    ended 3
    sleep 1
  done
  docker compose exec -T shell parosctl status cell >&2 || true
  ended 1
  fail "the cell is not available: \`docker compose ps' and \`docker compose logs' say why"
}

# ended LEAST: fails when LEAST machines or more ended by themselves, and says
# why. The loop of compose.yaml starts a machine again after each failure that a
# new start can cure.
ended() {
  local machines machine count old=() end
  machines=$(docker compose ps --all --status exited --services | grep '^parosd') || return 0
  count=$(wc -l <<<"$machines")
  [ "$count" -ge "$1" ] || return 0
  for machine in $machines; do
    end=$(docker compose logs --no-log-prefix --tail 5 "$machine" 2>&1) || true
    [[ "$end" != *"of another version"* ]] || old+=("$machine")
  done
  case ${#old[@]} in
    0)
      fail "$machine ended, and a new start does not help. The end of its log:
$end"
      ;;
    1)
      fail "the disk of ${old[0]} is of another version of paros, and this version cannot read it.
\`nix run .#compose -- wipe ${old[0]#parosd} --force' gives it an empty disk"
      ;;
    *)
      fail "the disks of ${old[*]} are of another version of paros, and this version cannot read them.
\`docker compose down -v' deletes the cell and its records. Then run this command again"
      ;;
  esac
}

# Whether the cell answers and has a controller.
available() {
  docker compose exec -T shell parosctl status cell --json 2>/dev/null |
    grep '"available":true' | grep -q '"controller_state":"up"'
}

wipe() {
  local n=$1
  [[ "$n" = [1-5] ]] || fail "\`wipe' takes one machine, 1 to 5"
  # A machine that has just lost its disk runs, so only the cell can say that
  # the records of this disk are on the other ones.
  [ "${2:-}" = --force ] ||
    { docker compose exec -T shell parosctl status cell || true; } | grep '^  Journal health  *- Healthy$' >/dev/null ||
    fail "the cell is not healthy, so a wipe now can delete records for ever: \`parosctl status cell' says why.
\`nix run .#compose -- wipe $n --force' does it anyway"
  docker compose rm --stop --force "parosd$n"
  docker volume rm "${COMPOSE_PROJECT_NAME:-paros}_disk$n"
  docker compose up --detach "parosd$n"
}

case "${1:-}" in
  "")
    up
    cat <<'TEXT'

This shell is on the network of the cell. Try:
  parosctl tenant create acme
  parosctl journal create acme/default/orders
  parosctl journal write acme/default/orders hello
  parosctl journal read acme/default/orders --follow
In another terminal, in the checkout:
  docker compose exec shell bash     one more shell
  docker compose kill parosd2        docker compose start parosd2
  docker compose pause parosd3       docker compose unpause parosd3
  docker compose stop                stops the cell and keeps its records
  docker compose down -v             deletes the cell
TEXT
    exec docker compose exec shell bash
    ;;
  up) up ;;
  wipe) wipe "${2:-}" "${3:-}" ;;
  help | -h | --help) sed -n '2,/^set /s/^# \{0,1\}//p' "$self" ;;
  *) fail "no command \`$1': give nothing, \`up' or \`wipe N'. \`docker compose' does the rest" ;;
esac

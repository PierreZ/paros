#!/usr/bin/env bash
# The cell of compose.yaml: five parosd, each in its own container. nix builds
# the image from this checkout. docs/demo.md is a tour.
#
#   nix run .#compose            build the image, start the cell, open a shell
#   nix run .#compose -- up      the same with no shell
#   nix run .#compose -- wipe N  give machine N (1 to 5) an empty disk
#
# `docker compose', in the checkout, does everything else.
set -euo pipefail
cd "$(dirname "$0")/.."

fail() {
  echo "compose: $*" >&2
  exit 1
}

up() {
  local image
  docker info >/dev/null 2>&1 || fail "Docker does not answer. \`nix run .#cell' runs a cell with no Docker"
  [ "$(uname -s)" = Linux ] || fail "nix builds the image on Linux only. \`nix run .#cell' runs a cell with no Docker"
  echo "Building the image"
  image=$(nix build .#image --no-link --print-out-paths) || fail "the image does not build"
  "$image" 2>/dev/null | docker load
  # A machine whose image changed starts again, on the same disk.
  docker compose up --detach --wait || fail "the cell does not start: \`docker compose logs' says why"
}

wipe() {
  local n=$1
  [[ "$n" = [1-5] ]] || fail "\`wipe' takes one machine, 1 to 5"
  docker compose rm --stop --force "parosd$n"
  docker volume rm "paros_disk$n"
  docker compose up --detach "parosd$n"
}

case "${1:-}" in
  "")
    up
    cat <<'TEXT'

This shell is on the network of the cell. Try:
  parosctl tenant create acme
  parosctl create acme/orders
  parosctl write acme/orders hello
  parosctl read acme/orders --follow
In another terminal, in the checkout:
  docker compose kill parosd2        docker compose start parosd2
  docker compose pause parosd3       docker compose unpause parosd3
  docker compose stop                stops the cell and keeps its records
  docker compose down -v             deletes the cell
TEXT
    exec docker compose exec shell bash
    ;;
  up) up ;;
  wipe) wipe "${2:-}" ;;
  *) fail "no command \`$1': give nothing, \`up' or \`wipe N'. \`docker compose' does the rest" ;;
esac

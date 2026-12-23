#!/usr/bin/env bash
# A cell of five parosd on this host that keeps running, to use and to break.
# It builds the programs of this checkout first.
#
#   nix run .#cell              start the cell, then a shell that has parosctl
#   nix run .#cell -- COMMAND   one command (or scripts/cell.sh COMMAND)
#
# `scripts/cell.sh help` lists the commands. docs/demo.md is a tour.
#
# CELL_DIR is the directory of the cell (default: .cell in the checkout), and
# CELL_PORT the port before the one of machine 1 (default: 4500). With both, two
# cells run side by side. CELL_PROGRAMS is a directory with a parosd and a
# parosctl to use, with no build.
set -euo pipefail
script=$(cd "$(dirname "$0")" && pwd -P)/$(basename "$0")
root=$(dirname "$(dirname "$script")")

dir=${CELL_DIR:-$root/.cell}
[[ "$dir" = /* ]] || dir=$PWD/$dir
base=${CELL_PORT:-4500}
programs=${CELL_PROGRAMS:-$root/target/release}
MACHINES="1 2 3 4 5"
# Seconds that a stop, or a start of the whole cell, can take.
LIMIT=120

usage() {
  cat <<'TEXT'
A cell of five parosd on this host.

  up               build, start every machine, and form the cell the first time.
                   A machine that runs an older build starts again
  shell            a shell that has parosctl, and `cell' for the commands below
  down             stop every machine. The records stay on the disk
  clean            stop every machine and delete the cell

  ps               each machine: its process, memory, CPU and disk
  logs [M]         follow the log of one machine, or of all
  kill M           end a machine at once, as a crash does (kill -9)
  stop M           ask a machine to end (SIGTERM)
  start M          start a machine that ended
  restart M        kill it, and start it again
  pause M          freeze a machine: it is there, and it does not answer
  resume M         end the pause
  wipe M           kill a machine, delete its disk, and start it empty

M is 1 to 5, an address as parosctl prints it, `controller' or `all'.
TEXT
}

fail() {
  echo "cell: $*" >&2
  exit 1
}

socket_of() { echo "127.0.0.1:$((base + $1))"; }
PAROS_CELL=$(for n in $MACHINES; do socket_of "$n"; done | paste -sd, -)
export PAROS_CELL
parosctl=$programs/parosctl

build() {
  if [ -z "${CELL_PROGRAMS:-}" ]; then
    local cargo=(cargo)
    # The flake pins the toolchain.
    if [ -z "${IN_NIX_SHELL:-}" ] && command -v nix >/dev/null; then
      cargo=(nix develop "$root" --command cargo)
    fi
    echo "Building parosd and parosctl"
    # The dev shell greets on stdout. Cargo prints on stderr.
    "${cargo[@]}" build --release --manifest-path "$root/Cargo.toml" -p parosd -p parosctl >/dev/null ||
      fail "the build failed"
  fi
  [ -x "$programs/parosd" ] && [ -x "$parosctl" ] || fail "no parosd and parosctl in $programs"
}

# running KIND N: prints the process id of machine N (KIND is pid) or of the
# loop that starts it (KIND is loop). It fails when that process is gone: the
# number in the file can then be the one of another program.
running() {
  local id command
  id=$(cat "$dir/$2.$1" 2>/dev/null) || return 1
  command=$(ps -ww -p "$id" -o command= 2>/dev/null) || return 1
  case "$1 $command" in
    "pid "*"--data $dir/$2" | "loop "*"machine-loop $2") echo "$id" ;;
    *) return 1 ;;
  esac
}

# The loop of machine N: 75 means "start me again", and every other code ends it.
machine_loop() {
  local n=$1 code=75
  while [ "$code" -eq 75 ] && [ ! -e "$dir/$n.ends" ]; do
    "$programs/parosd" --listen "$(socket_of "$n")" --data "$dir/$n" 2>&1 &
    echo $! >"$dir/$n.pid"
    code=0
    wait $! || code=$?
    echo "cell: parosd $n ended with code $code"
    # The pace of a start that fails again and again.
    [ "$code" -ne 75 ] || sleep 1
  done
}

start() {
  local n=$1
  running loop "$n" >/dev/null && return
  rm -f "$dir/$n.ends"
  # The shell says "Killed" on stderr: the line of the loop says it better.
  nohup bash "$script" machine-loop "$n" >>"$dir/$n.log" 2>/dev/null </dev/null &
  echo $! >"$dir/$n.loop"
}

# end SIGNAL N: ends machine N and its loop, and waits for both.
end() {
  local signal=$1 n=$2 id until=$((SECONDS + LIMIT))
  : >"$dir/$n.ends"
  while running loop "$n" >/dev/null || running pid "$n" >/dev/null; do
    if id=$(running pid "$n"); then
      kill "-$signal" "$id" 2>/dev/null || true
      # A machine in a pause takes the signal only after it.
      kill -CONT "$id" 2>/dev/null || true
    fi
    [ "$SECONDS" -lt "$until" ] || fail "machine $n did not end in $LIMIT seconds"
    sleep 0.1
  done
}

signal() {
  local id
  id=$(running pid "$2") || fail "machine $2 does not run"
  kill "-$1" "$id"
}

# The number of each machine that the text M names.
named() {
  local n m=$1
  if [ "$m" = all ]; then
    echo "$MACHINES"
    return
  fi
  if [ "$m" = controller ]; then
    m=$("$parosctl" status | sed -n 's/^  Controller  *- //p')
  fi
  for n in $MACHINES; do
    if [ "$m" = "$n" ] || [ "$m" = "$(socket_of "$n")" ]; then
      echo "$n"
      return
    fi
  done
  [ "$1" != controller ] || fail "no controller answers now"
  fail "\`$1' is no machine: say 1 to 5, an address, \`controller' or \`all'"
}

# each DONE COMMAND.. M: runs COMMAND on each machine that M names.
each() {
  local done=$1 machines n m=${*: -1}
  [ -d "$dir" ] || fail "there is no cell: \`up' starts one"
  machines=$(named "$m")
  for n in $machines; do
    "${@:2:$#-2}" "$n"
    echo "Machine $n ($(socket_of "$n")) $done"
  done
}

restart() { end KILL "$1"; start "$1"; }
wipe() { end KILL "$1"; rm -rf "${dir:?}/$1"; start "$1"; }

up() {
  local n printed until
  build
  mkdir -p "$dir"
  for n in $MACHINES; do
    if [ "$programs/parosd" -nt "$dir/$n.pid" ] && running pid "$n" >/dev/null; then
      echo "Machine $n runs an older build: it starts again"
      end TERM "$n"
    fi
    start "$n"
  done
  "$parosctl" init || fail "the cell is not ready: see $dir/1.log"
  # The first leaders and the first controller come after init.
  until=$((SECONDS + LIMIT))
  until printed=$("$parosctl" status 2>&1) && grep -q '^The cell is available' <<<"$printed"; do
    if [ "$SECONDS" -ge "$until" ]; then
      echo "$printed" >&2
      fail "the cell is not available after $LIMIT seconds"
    fi
    sleep 0.5
  done
}

list() {
  local n id
  printf '%-8s %-16s %-8s %8s %6s %9s %8s\n' MACHINE ADDRESS STATE PID CPU% MEMORY DISK
  for n in $MACHINES; do
    local state=ended cpu=- memory=- disk=-
    if id=$(running pid "$n"); then
      state=running
      case $(ps -p "$id" -o stat=) in T*) state=paused ;; esac
      cpu=$(ps -p "$id" -o %cpu= | tr -d ' ')
      memory=$(($(ps -p "$id" -o rss=) / 1024))M
    else
      id=-
    fi
    [ ! -d "$dir/$n" ] || disk=$(du -sh "$dir/$n" | cut -f1 | tr -d ' ')
    printf '%-8s %-16s %-8s %8s %6s %9s %8s\n' "$n" "$(socket_of "$n")" "$state" "$id" "$cpu" "$memory" "$disk"
  done
}

logs() {
  if [ "$1" = all ]; then
    exec tail -n 5 -F "$dir"/[1-5].log
  fi
  local n
  n=$(named "$1")
  exec tail -n 50 -F "$dir/$n.log"
}

in_a_shell() {
  mkdir -p "$dir/bin"
  ln -sf "$parosctl" "$dir/bin/parosctl"
  printf '#!/usr/bin/env bash\nexec bash %q "$@"\n' "$script" >"$dir/bin/cell"
  chmod +x "$dir/bin/cell"
  cat <<'TEXT'

This shell has `parosctl' and `cell'. Try:
  parosctl tenant create acme
  parosctl create acme/orders
  parosctl write acme/orders hello
  parosctl read acme/orders
  cell kill controller
  parosctl status
The cell runs on after you leave. `cell down' stops it, `cell help' says more.
TEXT
  export PATH="$dir/bin:$PATH" CELL_DIR="$dir" CELL_PORT="$base"
  exec "${SHELL:-bash}"
}

command=${1:-}
case "$command" in
  kill | stop | start | restart | pause | resume | wipe)
    [ $# -eq 2 ] || fail "\`$command' takes one machine: 1 to 5, an address, \`controller' or \`all'"
    ;;
esac
case "$command" in
  "") up; in_a_shell ;;
  up)
    up
    echo
    echo "The cell runs. \`nix run .#cell' gives a shell on it, or type:"
    echo "  export PATH=\"$programs:\$PATH\" PAROS_CELL=$PAROS_CELL"
    ;;
  shell) [ -d "$dir" ] || fail "there is no cell: \`up' starts one"; in_a_shell ;;
  down) each stopped end TERM all ;;
  clean)
    if [ -d "$dir" ]; then
      each stopped end KILL all
      rm -rf "$dir"
    fi
    echo "The cell is deleted"
    ;;
  ps) list ;;
  logs) logs "${2:-all}" ;;
  kill) each "is dead" end KILL "$2" ;;
  stop) each stopped end TERM "$2" ;;
  start) each runs start "$2" ;;
  restart) each "starts again" restart "$2" ;;
  pause) each "is frozen" signal STOP "$2" ;;
  resume) each "goes on" signal CONT "$2" ;;
  wipe) each "starts with an empty disk" wipe "$2" ;;
  machine-loop) machine_loop "$2" ;;
  help | -h | --help) usage ;;
  *) usage >&2; fail "\`$command' is no command" ;;
esac

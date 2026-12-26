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
# CELL_PORT the port before the one of machine 1 (default: 4500). The numbers of
# a machine are 1000 ports above. With both, two cells run side by side.
# CELL_PROGRAMS is a directory with a parosd and a parosctl to use, with no build.
set -euo pipefail
script=$(cd "$(dirname "$0")" && pwd -P)/$(basename "$0")
root=$(dirname "$(dirname "$script")")

# The real path of $1, which can name no directory yet.
real() {
  if [ -d "$1" ]; then (cd "$1" && pwd -P); else
    local up
    up=$(cd "$(dirname "$1")" && pwd -P) || return 1
    echo "$up/$(basename "$1")"
  fi
}

fail() {
  echo "cell: $*" >&2
  exit 1
}

dir=$(real "${CELL_DIR:-$root/.cell}") || fail "no directory can hold $CELL_DIR"
# Cargo puts them in CARGO_TARGET_DIR when it is set.
programs=${CELL_PROGRAMS:-${CARGO_TARGET_DIR:-$root/target}/release}
base=${CELL_PORT:-4500}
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
  metrics M        the numbers of one machine, as Prometheus reads them
  kill M           end a machine at once, as a crash does (kill -9)
  stop M           ask a machine to end (SIGTERM)
  start M          start a machine that ended
  restart M        kill it, and start it again
  pause M          freeze a machine: it is there, and it does not answer
  resume M         end the pause
  wipe M           kill a machine, delete its disk, and start it empty. The
                   cell must be Healthy, or give --force after M

M is 1 to 5, an address as parosctl prints it, `controller' or `all'.
TEXT
}

socket_of() { echo "127.0.0.1:$((base + $1))"; }
# Where Prometheus reads the numbers of machine N.
metrics_of() { echo "127.0.0.1:$((base + 1000 + $1))"; }
PAROS_CELL=$(for n in $MACHINES; do socket_of "$n"; done | paste -sd, -)
# `cell init' takes the first one, and every other command the second one.
export PAROS_CELL PAROS_UNIVERSE=$PAROS_CELL

# say N TEXT: what happened to machine N.
say() { echo "Machine $1 ($(socket_of "$1")) $2"; }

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
  [ -x "$programs/parosd" ] && [ -x "$programs/parosctl" ] || fail "no parosd and parosctl in $programs"
}

# The file `CELL' marks a directory that this script made.
exists() { [ -f "$dir/CELL" ]; }
needs_a_cell() { exists || fail "there is no cell in $dir: \`up' starts one"; }

unlock() {
  rm -f "${dir:?}/lock/pid"
  rmdir "${dir:?}/lock" 2>/dev/null || true
}

# One command at a time changes the machines. The lock names its process, so
# that the next command takes the one of a process that is gone.
lock() {
  local holder until=$((SECONDS + LIMIT))
  until mkdir "$dir/lock" 2>/dev/null; do
    holder=$(cat "$dir/lock/pid" 2>/dev/null) || holder=
    if [ -n "$holder" ] && ! kill -0 "$holder" 2>/dev/null; then
      unlock
      continue
    fi
    [ "$SECONDS" -lt "$until" ] || fail "another command works on the cell: if not, delete $dir/lock"
    sleep 0.1
  done
  echo $$ >"$dir/lock/pid"
  trap unlock EXIT
  trap 'exit 130' INT TERM
}

# running KIND N: prints the process id of machine N (KIND is pid) or of the
# loop that starts it (KIND is loop). It fails when that process is gone: the
# number in the file can then be the one of another program.
running() {
  local id command
  id=$(cat "$dir/$2.$1" 2>/dev/null) || return 1
  command=$(ps -ww -p "$id" -o command= 2>/dev/null) || return 1
  case "$1 $command" in
    "pid "*"--data $dir/$2" | "loop "*"machine-loop $2 $dir") echo "$id" ;;
    *) return 1 ;;
  esac
}

is_paused() { case $(ps -p "$1" -o stat=) in T*) ;; *) return 1 ;; esac; }

# The loop of machine N: 75 means "start me again", and every other code ends it.
machine_loop() {
  local n=$1 code=75
  while [ "$code" -eq 75 ] && [ ! -e "$dir/$n.ends" ]; do
    # `running` looks for the directory at the end of the line.
    "$programs/parosd" --listen "$(socket_of "$n")" --metrics "$(metrics_of "$n")" \
      --data "$dir/$n" 2>&1 &
    echo $! >"$dir/$n.pid"
    code=0
    wait $! || code=$?
    echo "cell: parosd $n ended with code $code"
    # The pace of a start that fails again and again.
    [ "$code" -ne 75 ] || sleep 1
  done
}

launch() {
  local n=$1
  running loop "$n" >/dev/null && return
  # A machine can live on after its loop was killed.
  end KILL "$n"
  rm -f "${dir:?}/${n:?}.ends"
  # The shell says "Killed" on stderr: the line of the loop says it better.
  nohup bash "$script" machine-loop "$n" "$dir" >>"$dir/$n.log" 2>/dev/null </dev/null &
  echo $! >"$dir/$n.loop"
}

# Whether machine N listens and lives on for a moment. A parosd whose port is
# taken ends at once, while the port answers.
lives() {
  local n=$1 id again until=$((SECONDS + 15))
  while [ "$SECONDS" -lt "$until" ]; do
    if id=$(running pid "$n") && (exec 3<>"/dev/tcp/127.0.0.1/$((base + n))") 2>/dev/null; then
      sleep 0.3
      again=$(running pid "$n") && [ "$again" = "$id" ] && return
    fi
    running loop "$n" >/dev/null || return 1
    sleep 0.1
  done
  return 1
}

must_live() {
  local cell="nix run .#cell --"
  lives "$1" && return
  # The command that the person types must name this cell, not the default one.
  [ -z "${CELL_DIR:-}" ] || cell="CELL_DIR=$(printf %q "$dir") CELL_PORT=$base $cell"
  tail -n 4 "$dir/$1.log" >&2
  if tail -n 4 "$dir/$1.log" | grep -q "of another version"; then
    fail "the disk of machine $1 is of another version of paros, and this version cannot read it." \
      "\`$cell clean' deletes the cell and its records, then run this command again." \
      "When the other disks are good, \`$cell wipe $1 --force' empties this one only"
  fi
  fail "machine $1 does not stay up on $(socket_of "$1"). Its log is $dir/$1.log." \
    "When another cell has the port, give this one its own CELL_DIR and CELL_PORT (4600)"
}

start() {
  local id
  if id=$(running pid "$1") && is_paused "$id"; then
    fail "machine $1 is paused: \`resume $1' ends it"
  fi
  launch "$1"
  must_live "$1"
  say "$1" runs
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

stop() {
  end "$1" "$3"
  say "$3" "$2"
}

# signal SIGNAL TEXT N: a machine that does not run stays as it is.
signal() {
  local id
  if id=$(running pid "$3"); then
    kill "-$1" "$id"
    say "$3" "$2"
  else
    say "$3" "does not run"
  fi
}

restart() {
  end KILL "$1"
  start "$1"
}

wipe() {
  end KILL "$1"
  rm -rf "${dir:?}/${1:?}"
  say "$1" "lost its disk"
  start "$1"
}

# The number of each machine that the text M names.
named() {
  local n m=$1
  if [ "$m" = all ]; then
    echo "$MACHINES"
    return
  fi
  if [ "$m" = controller ]; then
    m=$("$programs/parosctl" status cell --json | sed -n 's/.*"controller":"\([^"]*\)","controller_state":"up".*/\1/p')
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

# each COMMAND.. M: runs COMMAND on each machine that M names.
each() {
  local machines n
  needs_a_cell
  machines=$(named "${*: -1}")
  lock
  for n in $machines; do "${@:1:$#-1}" "$n"; done
}

up() {
  local n id printed until
  build
  if ! exists; then
    [ ! -e "$dir" ] || [ -z "$(ls -A "$dir")" ] || fail "$dir holds other files: choose another CELL_DIR"
    mkdir -p "$dir"
    : >"$dir/CELL"
  fi
  lock
  for n in $MACHINES; do
    if id=$(running pid "$n"); then
      if [ "$programs/parosd" -nt "$dir/$n.pid" ]; then
        say "$n" "runs an older build: it starts again"
        end TERM "$n"
      elif is_paused "$id"; then
        signal CONT "goes on" "$n"
      fi
    fi
    launch "$n"
  done
  for n in $MACHINES; do must_live "$n"; done
  "$programs/parosctl" cell init || fail "the cell is not ready. The logs are $dir/1.log to 5.log"
  # The first leaders and the first controller come after init.
  until=$((SECONDS + LIMIT))
  until printed=$("$programs/parosctl" status cell --json 2>&1) && grep -q '"controller_state":"up"' <<<"$printed"; do
    if [ "$SECONDS" -ge "$until" ]; then
      echo "$printed" >&2
      fail "the cell is not available after $LIMIT seconds"
    fi
    sleep 0.5
  done
  # A shell takes the place of this process, and no trap runs then.
  unlock
}

# It deletes only what this script made, and leaves the empty directory.
clean() {
  local n
  if ! exists; then
    echo "There is no cell in $dir"
    return
  fi
  lock
  for n in $MACHINES; do
    end KILL "$n"
    rm -rf "${dir:?}/${n:?}"
    rm -f "${dir:?}/${n:?}.log" "${dir:?}/${n:?}.pid" "${dir:?}/${n:?}.loop" "${dir:?}/${n:?}.ends"
  done
  # The shell of the cell finds its commands in bin, also after this.
  if [ -z "${CELL_SHELL:-}" ]; then
    rm -f "${dir:?}/bin/parosctl" "${dir:?}/bin/cell" "${dir:?}/CELL"
    rmdir "${dir:?}/bin" 2>/dev/null || true
  fi
  echo "The cell is deleted"
}

list() {
  local n id
  needs_a_cell
  printf '%-8s %-16s %-8s %8s %6s %9s %8s\n' MACHINE ADDRESS STATE PID CPU% MEMORY DISK
  for n in $MACHINES; do
    local state=ended cpu=- memory=- disk=-
    if id=$(running pid "$n"); then
      state=running
      ! is_paused "$id" || state=paused
      cpu=$(ps -p "$id" -o %cpu= | tr -d ' ')
      memory=$(($(ps -p "$id" -o rss=) / 1024))M
    else
      id=-
    fi
    [ ! -d "$dir/$n" ] || disk=$(du -sh "$dir/$n" | cut -f1 | tr -d ' ')
    printf '%-8s %-16s %-8s %8s %6s %9s %8s\n' "$n" "$(socket_of "$n")" "$state" "$id" "$cpu" "$memory" "$disk"
  done
}

numbers() {
  local n at line silent size='' text='' is_text='' LC_ALL=C
  needs_a_cell
  n=$(named "$1")
  [ "$1" != all ] || fail "\`metrics' takes one machine"
  at=$(metrics_of "$n")
  # Bash itself makes the call, so that no other program is needed.
  silent="machine $n does not answer at http://$at/metrics: \`ps' says whether it runs"
  { exec 3<>"/dev/tcp/${at%:*}/${at#*:}"; } 2>/dev/null || fail "$silent"
  printf 'GET /metrics HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n' "$at" >&3
  # A frozen machine takes the call and never answers.
  while IFS= read -r -t 5 line <&3; do
    # The text comes after the first empty line.
    if [ -n "$is_text" ]; then
      text+=$line$'\n'
      continue
    fi
    case "$line" in
      "Content-Length: "*) size=${line//[!0-9]/} ;;
      $'\r') is_text=yes ;;
    esac
  done
  [ -n "$is_text" ] || fail "$silent"
  [ "${#text}" = "$size" ] || fail "machine $n gave only a part of its numbers: run the command again"
  printf %s "$text"
}

logs() {
  local n machines files=()
  needs_a_cell
  machines=$(named "$1")
  for n in $machines; do files+=("$dir/$n.log"); done
  exec tail -n 20 -F "${files[@]}"
}

in_a_shell() {
  needs_a_cell
  mkdir -p "$dir/bin"
  ln -sf "$(real "$programs")/parosctl" "$dir/bin/parosctl"
  printf '#!/usr/bin/env bash\nexec bash %q "$@"\n' "$script" >"$dir/bin/cell"
  chmod +x "$dir/bin/cell"
  cat <<'TEXT'

This shell has `parosctl' and `cell'. Try:
  parosctl tenant create acme
  parosctl journal create acme/default/orders
  parosctl journal write acme/default/orders hello
  parosctl journal read acme/default/orders
  cell kill controller
  parosctl status cell
The cell runs on after you leave. `cell down' stops it, `cell help' says more.
TEXT
  export PATH="$dir/bin:$PATH" CELL_DIR="$dir" CELL_PORT="$base" CELL_SHELL=1
  exec "${SHELL:-bash}"
}

command=${1:-}
case "$command" in
  kill | stop | start | restart | pause | resume | wipe | metrics)
    [ $# -eq 2 ] || [ "$1 $# ${3:-}" = "wipe 3 --force" ] || fail "\`$command' takes one machine: 1 to 5, an address, \`controller' or \`all'"
    ;;
esac
case "$command" in
  "")
    up
    in_a_shell
    ;;
  up)
    up
    echo
    echo "Prometheus reads the numbers of machine 1 at http://$(metrics_of 1)/metrics, and so on."
    echo "The cell runs. The same command with no \`up' gives a shell on it, or type:"
    echo "  export PATH=\"$(real "$programs"):\$PATH\" PAROS_UNIVERSE=$PAROS_UNIVERSE"
    ;;
  shell) in_a_shell ;;
  down) each stop TERM stopped all ;;
  clean) clean ;;
  ps) list ;;
  metrics) numbers "$2" ;;
  logs) logs "${2:-all}" ;;
  kill) each stop KILL "is dead" "$2" ;;
  stop) each stop TERM stopped "$2" ;;
  start) each start "$2" ;;
  restart) each restart "$2" ;;
  pause) each signal STOP "is frozen" "$2" ;;
  resume) each signal CONT "goes on" "$2" ;;
  wipe)
    [ "$2" != all ] || fail "a wipe of every machine loses the cell: \`clean' does that"
    needs_a_cell
    # A machine that has just lost its disk runs, so only the cell can say that
    # the records of this disk are on the other ones.
    [ "${3:-}" = --force ] ||
      { "$programs/parosctl" status cell || true; } | grep '^  Journal health  *- Healthy$' >/dev/null ||
      fail "the cell is not healthy, so a wipe now can delete records for ever: \`parosctl status cell' says why." \
        "\`wipe $2 --force' does it anyway"
    each wipe "$2"
    ;;
  machine-loop) machine_loop "$2" ;;
  help | -h | --help) usage ;;
  *)
    usage >&2
    fail "\`$command' is no command"
    ;;
esac

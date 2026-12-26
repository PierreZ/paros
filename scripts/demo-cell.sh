#!/usr/bin/env bash
# A cell of five parosd processes on this host: real sockets, a real disk.
#
#   scripts/demo-cell.sh [DIR_OF_THE_PROGRAMS]
#
# The default is where Cargo puts a release build.
# It forms the cell with `parosctl cell init`, kills the five processes with -9,
# starts them again at once, and waits until the cell is back, three times.
# "Back" means that each of the two journals of the cell has a leader and
# answers a read (`crates/bin/parosd/examples/cell_journals.rs`).
# Between the two, it runs the commands of docs/demo.md: it creates a journal,
# writes to it, kills one machine and then the controller. After each step the
# journal must hold every record, one time.
# promtool of Prometheus reads the numbers of each machine.
# Each parosd starts with a low limit of open files, which it must raise.
# It also checks that a parosd which cannot listen starts again, what a
# parosd refuses, and how it stops. On Linux it needs strace, which the Nix dev
# shell has. The `checks` job of rust.yml runs it on a debug build.
#
# The steps of the page are in scripts/lib/demo-steps.sh. DEMO_MEASURE=1 also
# prints the CPU time of one idle parosd, and what it writes to its disk. DEMO_LOGS=DIR keeps the log of each parosd.
# DEMO_BREAK=forget is the control: it kills all five and deletes the disks of
# two nodes of the journal, and the script must fail.
set -euo pipefail
cd "$(dirname "$0")/.."

programs=$(realpath "${1:-${CARGO_TARGET_DIR:-target}/release}")
parosd=$programs/parosd
parosctl=$programs/parosctl
journals=$programs/examples/cell_journals
for program in "$parosd" "$parosctl" "$journals"; do
  [ -x "$program" ] || {
    echo "demo-cell: no program $program. This builds it:" >&2
    echo "  nix develop --command cargo build --release -p parosd -p parosctl --bins --examples" >&2
    exit 1
  }
done

logs=
if [ -n "${DEMO_LOGS:-}" ]; then
  mkdir -p "$DEMO_LOGS"
  logs=$(realpath "$DEMO_LOGS")
fi

# The programs themselves, because a build with other packages can turn on more
# features than the one that scripts/check-runtime.sh reads. A runtime leaves the
# paths of its sources in the program. The client is on tokio, so it shows that
# the search finds them.
on_tokio() { grep -qaE '/tokio-[0-9.]+/src/runtime/' "$1"; }
on_tokio "$journals" || {
  echo "demo-cell: the search for tokio does not find it in $journals" >&2
  exit 1
}
! on_tokio "$parosd" || {
  echo "demo-cell: $parosd has the runtime of tokio" >&2
  exit 1
}

MACHINES="1 2 3 4 5"
LIMIT=120
# shellcheck source=scripts/lib/demo-steps.sh
. scripts/lib/demo-steps.sh
# The soft limit of open files that each parosd starts with.
FEW=24

# With no symbolic link: parosd prints its real directory.
work=$(cd "$(mktemp -d)" && pwd -P)
# Every parosd gets a relative --data, from this directory.
cd "$work"

# stop SIGNAL N..: ends the parosd N.. and their loops, and prints nothing.
# A loop that waits before its next start has no parosd now, so each round
# sends the signal again.
stop() {
  local signal=$1 n left end=$((SECONDS + LIMIT))
  shift
  while true; do
    left=
    for n in "$@"; do
      kill -0 "${loops[$n]}" 2>/dev/null || continue
      left="$left $n"
      [ ! -f "$n.pid" ] || kill "-$signal" "$(cat "$n.pid")" 2>/dev/null || true
    done
    [ -n "$left" ] || return 0
    [ "$SECONDS" -lt "$end" ] || fail "parosd$left did not end on SIG$signal in $LIMIT seconds"
    sleep 0.05
  done
}

stop_all() {
  : >stopping
  stop KILL "${!loops[@]}"
  [ -z "${holder:-}" ] || kill "$holder" 2>/dev/null || true
  wait 2>/dev/null || true
}

finish() {
  local code=$?
  trap - EXIT
  stop_all
  [ -z "$logs" ] || cp ./*.log "$logs" || true
  if [ "$code" -ne 0 ]; then
    local log
    for log in *.log; do
      [ -f "$log" ] || continue
      echo "--- the end of $log" >&2
      tail -n 50 "$log" >&2
    done
    echo "demo-cell: FAILED" >&2
  fi
  cd /
  rm -rf "$work"
  exit "$code"
}
trap finish EXIT
trap 'exit 130' INT TERM

kill_machines() { stop KILL "$@"; }
start_machine() { start "$1"; }
wipe_machine() {
  stop KILL "$1"
  rm -r "./cell/${1:?}"
  start "$1"
}

# Ten free ports: the machines, then their numbers. They are below the ports that the system gives to a
# program that names none, so no parosctl takes the port of a dead parosd.
ports=$(python3 -c '
import random, socket
held = []
while len(held) < 10:
    one = socket.socket()
    try:
        one.bind(("127.0.0.1", random.randrange(15000, 30000)))
        held.append(one)
    except OSError:
        one.close()
print(*(one.getsockname()[1] for one in held))
')
socket_of() { echo "127.0.0.1:$(cut -d' ' -f"$1" <<<"$ports")"; }
numbers_of() { socket_of "$((5 + $1))"; }
PAROS_CELL=$(for n in $MACHINES; do socket_of "$n"; done | paste -sd,)
export PAROS_CELL PAROS_UNIVERSE=$PAROS_CELL
# The commands below are the ones of docs/demo.md, as a person types them
# (scripts/check-demo.sh).
export PATH="$programs:$PATH"
export PAROS_TIMEOUT=$LIMIT

# The loop of each machine, by its number.
declare -A loops

# One machine: 75 means "start me again", and every other code ends the loop.
machine() {
  local n=$1 code=0
  while [ ! -e stopping ]; do
    # FEW files are not enough for a machine: parosd must raise the limit.
    (ulimit -Sn "$FEW" && exec "$parosd" --listen "$(socket_of "$n")" --metrics "$(numbers_of "$n")" --data "./cell/$n") 2>>"$n.log" &
    echo $! >"$n.pid"
    code=0
    wait $! || code=$?
    echo "ended with $code" >>"$n.log"
    [ "$code" -eq 75 ] || break
    # The pace of a start that fails again and again.
    sleep 0.5
  done
  echo "$code" >"$n.code"
}

start() {
  rm -f "$1.pid" "$1.code"
  # The shell says "Killed" on stderr. The one of parosd goes to its log.
  machine "$1" 2>/dev/null &
  loops[$1]=$!
}

# refused TEXT ARGS..: a parosd that must end with code 70 and TEXT. The array
# `under` is a command that runs it.
under=()
refused() {
  local text=$1 printed code=0
  shift
  printed=$(timeout "$LIMIT" ${under[@]+"${under[@]}"} "$parosd" "$@" 2>&1) || code=$?
  [ "$code" -eq 70 ] || fail "parosd $*: code $code, not 70: $printed"
  grep -qF -- "$text" <<<"$printed" || fail "parosd $*: no \`$text' in: $printed"
}

echo "== five parosd start on $PAROS_CELL"
for n in $MACHINES; do start "$n"; done

echo "== parosctl cell init"
began=$(now)
first=$(timeout "$LIMIT" parosctl cell init) || fail "init failed"
echo "$first"
echo "init took $(since "$began")"
grep -qx "Cell formed with 5 nodes" <<<"$first" || fail "init did not say that the cell is formed"
ready=$(grep -E '^127\.0\.0\.1:[0-9]+ +ready$' <<<"$first" | sort -u | wc -l)
[ "$ready" -eq 5 ] || fail "$ready different machines are ready, not 5"

echo "== parosctl cell init again goes on with the plan"
again=$(timeout "$LIMIT" parosctl cell init) || fail "the second init failed"
[ "$again" = "$first" ] || fail "the second init printed: $again"

# The election of the first leaders can take longer than init.
WORK="The journals of the cell work"
journals_work() { wait_until "$(printf '%q' "$journals")" "$WORK" "$LIMIT"; }
journals_work
echo "the journals of the cell work $(since "$began") after the start of init"

if [ -d "/proc/$(cat 1.pid)/fd" ]; then
  echo "== open files after init"
  most=0
  for n in $MACHINES; do
    files=$(find "/proc/$(cat "$n.pid")/fd" -mindepth 1 | wc -l)
    echo "parosd $n: $files open files"
    [ "$files" -le "$most" ] || most=$files
  done
  # Else the low limit shows nothing.
  [ "$most" -gt "$FEW" ] || fail "no parosd needs more than $FEW open files"
fi

if [ "${DEMO_MEASURE:-}" = 1 ]; then
  echo "== CPU of an idle parosd"
  ticks() { awk '{ print $14 + $15 }' "/proc/$(cat 1.pid)/stat"; }
  written() { awk '/^write_bytes/ { print $2 }' "/proc/$(cat "$1.pid")/io"; }
  before=$(ticks)
  declare -A bytes
  for n in $MACHINES; do bytes[$n]=$(written "$n"); done
  sleep 10
  awk -v t=$(($(ticks) - before)) -v hz="$(getconf CLK_TCK)" \
    'BEGIN { printf "parosd 1: %.1f %% of one core in 10 s\n", 10 * t / hz }'
  for n in $MACHINES; do
    echo "parosd $n: $((($(written "$n") - bytes[$n]) / 10000)) kB/s written to the disk"
  done
fi

step_first_record
step_claim
[ "${DEMO_BREAK:-}" != forget ] || step_forget
step_a_machine_dies
step_the_controller_dies

for round in 1 2 3; do
  echo "== kill -9 of all five, and a start at once ($round of 3)"
  # shellcheck disable=SC2086
  stop KILL $MACHINES
  for n in $MACHINES; do start "$n"; done
  began=$(now)
  wait_until "parosctl cell init" "^Cell formed with 5 nodes$" "$LIMIT"
  journals_work
  echo "all five are back after $(since "$began")"
  read_all
  wrote parosctl journal write acme/default/orders "restart $round"
done
back=$(timeout "$LIMIT" parosctl cell init) || fail "the last init failed"
[ "$back" = "$first" ] || fail "the cell came back as: $back"

echo "== the cell that came back has a controller"
began=$(now)
controller >/dev/null
echo "a controller is there $(since "$began") after the last start"
parosctl tenant create later
says "$AVAILABLE" parosctl status cell

echo "== Prometheus reads the numbers of each machine"
# number N NAME: a number of machine N with no label.
number() { sed -n "s/^$2 //p" "numbers.$1"; }
one_controller() {
  local n sum=0
  for n in $MACHINES; do
    python3 -c 'import sys, urllib.request as web
no_proxy = web.build_opener(web.ProxyHandler({}))
print(no_proxy.open(sys.argv[1], timeout=10).read().decode(), end="")' \
      "http://$(numbers_of "$n")/metrics" >"numbers.$n" || return
    sum=$((sum + $(number "$n" paros_cell_controller)))
  done
  [ "$sum" -eq 1 ]
}
end=$((SECONDS + LIMIT))
until one_controller; do
  [ "$SECONDS" -lt "$end" ] || fail "the numbers do not name one controller in $LIMIT seconds"
  sleep 0.1
done
for n in $MACHINES; do
  promtool check metrics <"numbers.$n" || fail "promtool refuses the numbers of machine $n"
done
grep -q '^paros_store_writes_total{store="node",outcome="ok"} [1-9]' numbers.? ||
  fail "no machine counts the writes of its nodes"

echo "== a parosd whose port is taken starts again until it is free"
stop TERM 5
mv 5.log 5-before.log
python3 -c '
import socket, sys, time
one = socket.create_server(("127.0.0.1", int(sys.argv[1])))
print("held", flush=True)
time.sleep(float(sys.argv[2]))
' "$(cut -d' ' -f5 <<<"$ports")" "$LIMIT" >holder.out &
holder=$!
wait_until "cat holder.out" held "$LIMIT"
start 5
wait_until "cat 5.log" "ended with 75" "$LIMIT"
kill "$holder"
wait_until "parosctl cell init" "^Cell formed with 5 nodes$" "$LIMIT"
journals_work

echo "== a machine whose port for the numbers is taken runs, and gets it later"
stop TERM 5
mv 5.log 5-before-numbers.log
python3 -c '
import socket, sys, time
one = socket.create_server(("127.0.0.1", int(sys.argv[1])))
print("held", flush=True)
time.sleep(float(sys.argv[2]))
' "$(numbers_of 5 | cut -d: -f2)" "$LIMIT" >holder-numbers.out &
holder=$!
wait_until "cat holder-numbers.out" held "$LIMIT"
start 5
wait_until "cat 5.log" "no metrics at" "$LIMIT"
wait_until "parosctl cell init" "^Cell formed with 5 nodes$" "$LIMIT"
kill "$holder"
wait_until "cat 5.log" "INFO metrics at" "$LIMIT"
journals_work

echo "== what a parosd refuses"
refused "another parosd uses $work/cell/1" --listen "$(socket_of 1)" --data ./cell/1
refused "is not a path in UTF-8" --listen "$(socket_of 1)" --data $'./cell/\xff'
refused "needs a port of its own" --listen "$(socket_of 1)" --metrics "$(socket_of 1)" --data ./cell/6
refused "is not an address" --listen 127.0.0.1:0 --data ./cell/6
refused "invalid value" --listen not-an-address --data ./cell/6

echo "== a damaged manifest makes a new machine, and the journals go on"
stop TERM 1
rm cell/1/manifest/*.hint
start 1
wait_until "cat 1.log" "the manifest is damaged.* that it deletes: [1-9]" "$LIMIT"
wait_until "parosctl cell init" "$(socket_of 1) .*lost its disk" "$LIMIT"
journals_work
read_all

# Machine 1 lost its disk above, so these are losses two to four.
step_three_disks_are_lost

echo "== SIGTERM ends each parosd with code 0"
# shellcheck disable=SC2086
stop TERM $MACHINES
for n in $MACHINES; do
  [ "$(cat "$n.code")" -eq 0 ] || fail "parosd $n ended with $(cat "$n.code")"
done
refused "the machine moved" --listen "$(socket_of 1)" --data ./cell/2

if [ "$(uname)" = Linux ]; then
  echo "== a system that refuses io_uring: parosd says so, and runs on nothing else"
  under=(strace -f -o /dev/null -e trace=io_uring_setup -e inject=io_uring_setup:error=EPERM)
  refused "the system refuses io_uring" --listen "$(socket_of 1)" --data ./cell/1
  under=()
fi

if grep -n "panicked\|ended with 70" ./*.log; then
  fail "a parosd broke"
fi
echo "parosd starts after a code 75: $(cat ./*.log | grep -c 'ended with 75' || true)"
echo "demo-cell: every step passed"

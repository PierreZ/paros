#!/usr/bin/env bash
# A cell of five parosd processes on this host: real sockets, a real disk.
#
#   scripts/demo-cell.sh [DIR_OF_THE_PROGRAMS]     (default: target/release)
#
# It forms the cell with `parosctl init`, kills the five processes with -9,
# starts them again at once, and waits until the cell is back, three times.
# "Back" means that each of the two journals of the cell has a leader and
# answers a read (`crates/bin/parosd/examples/cell_journals.rs`).
# Between the two, it runs the commands of docs/demo.md: it creates a journal,
# writes to it, kills one machine and then the controller. After each step the
# journal must hold every record, one time.
# Each parosd starts with a low limit of open files, which it must raise.
# It also checks that a parosd which cannot listen starts again, what a
# parosd refuses, and how it stops. The `checks` job of
# rust.yml runs it on a debug build.
#
# Each wait looks again until it sees the text, and fails after LIMIT
# seconds. DEMO_MEASURE=1 also prints the CPU time of one idle parosd,
# and what it writes to its disk. DEMO_LOGS=DIR keeps the log of each parosd.
# PAROS_DEMO_BREAK=forget is the control: it deletes the disks of two nodes of the
# journal at once, and the script must fail.
set -euo pipefail
cd "$(dirname "$0")/.."

programs=$(realpath "${1:-target/release}")
parosd=$programs/parosd
parosctl=$programs/parosctl
journals=$programs/examples/cell_journals
for program in "$parosd" "$parosctl" "$journals"; do
  [ -x "$program" ] || { echo "demo-cell: no program $program: build it first" >&2; exit 1; }
done

logs=
if [ -n "${DEMO_LOGS:-}" ]; then
  mkdir -p "$DEMO_LOGS"
  logs=$(realpath "$DEMO_LOGS")
fi

MACHINES="1 2 3 4 5"
LIMIT=120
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

fail() {
  echo "demo-cell: $*" >&2
  exit 1
}

# Seconds since the start of the script, with a tenth.
now() { awk '{ print $1 }' /proc/uptime 2>/dev/null || date +%s; }
since() { awk -v a="$1" -v b="$(now)" 'BEGIN { printf "%.1f s", b - a }'; }

# wait_until COMMAND TEXT LIMIT: runs COMMAND until a line matches TEXT.
wait_until() {
  local command=$1 text=$2 end=$((SECONDS + $3)) printed=
  while [ "$SECONDS" -lt "$end" ]; do
    printed=$(timeout $((end - SECONDS)) bash -c "$command" 2>&1) || true
    if grep -q -- "$text" <<<"$printed"; then
      return 0
    fi
    # Only the pace of the asking: the limit ends the wait.
    sleep 0.1
  done
  echo "$printed" >&2
  fail "\`$command' did not print \`$text' in $3 seconds"
}

# Five free ports. They are below the ports that the system gives to a
# program that names none, so no parosctl takes the port of a dead parosd.
ports=$(python3 -c '
import random, socket
held = []
while len(held) < 5:
    one = socket.socket()
    try:
        one.bind(("127.0.0.1", random.randrange(15000, 30000)))
        held.append(one)
    except OSError:
        one.close()
print(*(one.getsockname()[1] for one in held))
')
socket_of() { echo "127.0.0.1:$(cut -d' ' -f"$1" <<<"$ports")"; }
PAROS_CELL=$(for n in $MACHINES; do socket_of "$n"; done | paste -sd,)
export PAROS_CELL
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
    (ulimit -Sn "$FEW" && exec "$parosd" --listen "$(socket_of "$n")" --data "./cell/$n") 2>>"$n.log" &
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

# refused TEXT ARGS..: a parosd that must end with code 70 and TEXT.
refused() {
  local text=$1 printed code=0
  shift
  printed=$(timeout "$LIMIT" "$parosd" "$@" 2>&1) || code=$?
  [ "$code" -eq 70 ] || fail "parosd $*: code $code, not 70: $printed"
  grep -qF -- "$text" <<<"$printed" || fail "parosd $*: no \`$text' in: $printed"
}

echo "== five parosd start on $PAROS_CELL"
for n in $MACHINES; do start "$n"; done

echo "== parosctl init"
began=$(now)
first=$(timeout "$LIMIT" parosctl init) || fail "init failed"
echo "$first"
echo "init took $(since "$began")"
grep -qx "The cell is ready" <<<"$first" || fail "init did not say that the cell is ready"
ready=$(grep -E '^  127\.0\.0\.1:[0-9]+ +- ready$' <<<"$first" | sort -u | wc -l)
[ "$ready" -eq 5 ] || fail "$ready different machines are ready, not 5"

echo "== parosctl init again goes on with the plan"
again=$(timeout "$LIMIT" parosctl init) || fail "the second init failed"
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

# says TEXT COMMAND..: COMMAND prints a line that matches TEXT.
says() {
  local text=$1 command
  shift
  printf -v command '%q ' "$@"
  wait_until "$command" "$text" "$LIMIT"
}

# wrote parosctl write JOURNAL RECORD: adds one record to the journal.
written=()
wrote() {
  local said
  # One time: a write with no answer can still land, and then a second
  # one writes the record two times.
  said=$("$@") || fail "the write of \`${*: -1}' failed"
  echo "$said"
  [ "$said" = "Committed (position ${#written[@]})" ] || fail "the write is at another position"
  written+=("${*: -1}")
}

# The journal holds each record that was written, one time, in order.
read_all() {
  local held
  local wrong="the journal does not give its records"
  held=$(parosctl read acme/orders) || fail "$wrong"
  [ "$held" = "$(printf '%s\n' "${written[@]}")" ] || fail "$wrong, but: $held"
  echo "the journal holds its ${#written[@]} records"
}

# The number of the machine that `status' names as the controller.
controller() {
  local at n
  says "^  Controller  *- 127[0-9.:]*$" parosctl status
  at=$(parosctl status | sed -n 's/^  Controller  *- //p')
  for n in $MACHINES; do [ "$(socket_of "$n")" != "$at" ] || echo "$n"; done
}

# `status' names a controller, and it is not machine N.
controller_is_not() {
  local command="parosctl status | grep '^  Controller  ' | grep -v -- '- $(socket_of "$1")\$'"
  wait_until "$command" "- 127[0-9.:]*$" "$LIMIT"
}

echo "== a tenant, a journal, a record"
began=$(now)
parosctl tenant create acme
parosctl create acme/orders
wrote parosctl write acme/orders hello
read_all
echo "the first record is back $(since "$began") after the creation of the tenant"
# The input, and a reader that ends when it has every record.
seq 1 3 | parosctl write acme/orders || fail "the write of the input failed"
written+=(1 2 3)
followed=$(parosctl read acme/orders --follow --limit 4) || fail "the reader failed"
[ "$followed" = "$(printf '%s\n' "${written[@]}")" ] || fail "the reader has: $followed"
says "^  1. acme$" parosctl tenant list
says "^  1. acme/orders$" parosctl list acme
parosctl show acme/orders
says "^The cell is available\.$" parosctl status
parosctl status

if [ "${PAROS_DEMO_BREAK:-}" = forget ]; then
  echo "== the control: two nodes of the journal lose their disks at once"
  # The first command after this one must not wait for long.
  export PAROS_TIMEOUT=20
  # The first node of each row: one whole column of the grid, and no row is left.
  nodes=$(parosctl show acme/orders | sed -n 's/^.*row [0-9]*: \([0-9.:]*\),.*/\1/p')
  lost=
  for n in $MACHINES; do
    ! grep -qxF "$(socket_of "$n")" <<< "$nodes" || lost="$lost $n"
  done
  if [ "$(wc -w <<< "$lost")" != 2 ]; then
    echo "demo-cell: the control found the machines '$lost', and needs two" >&2
    exit 1
  fi
  # shellcheck disable=SC2086
  stop KILL $lost
  for n in $lost; do
    rm -r "./cell/$n"
    start "$n"
  done
  read_all
fi

echo "== one machine dies: the journal goes on"
leads=$(controller)
other=$((leads % 5 + 1))
stop KILL "$other"
says "$(socket_of "$other") does not answer" parosctl status
says "$(socket_of "$other")  *- .* (does not answer)$" parosctl show acme/orders
wrote parosctl write acme/orders "one machine is dead"
read_all
start "$other"
says "^The cell is available\.$" parosctl status

echo "== the controller dies: another machine takes its place"
leads=$(controller)
stop KILL "$leads"
began=$(now)
controller_is_not "$leads"
echo "another machine is the controller $(since "$began") after it died"
parosctl create acme/bills
wrote parosctl write acme/orders "the controller is dead"
read_all
start "$leads"
says "^The cell is available\.$" parosctl status

for round in 1 2 3; do
  echo "== kill -9 of all five, and a start at once ($round of 3)"
  # shellcheck disable=SC2086
  stop KILL $MACHINES
  for n in $MACHINES; do start "$n"; done
  began=$(now)
  wait_until "parosctl init" "The cell is ready" "$LIMIT"
  journals_work
  echo "all five are back after $(since "$began")"
  read_all
  wrote parosctl write acme/orders "restart $round"
done
back=$(timeout "$LIMIT" parosctl init) || fail "the last init failed"
[ "$back" = "$first" ] || fail "the cell came back as: $back"

echo "== the cell that came back has a controller"
began=$(now)
controller >/dev/null
echo "a controller is there $(since "$began") after the last start"
parosctl tenant create later
says "^The cell is available\.$" parosctl status

echo "== a parosd whose port is taken starts again until it is free"
stop TERM 5
mv 5.log 5-before.log
python3 -c '
import socket, sys, time
one = socket.create_server(("127.0.0.1", int(sys.argv[1])))
print("held", flush=True)
time.sleep(float(sys.argv[2]))
' "${ports##* }" "$LIMIT" >holder.out &
holder=$!
wait_until "cat holder.out" held "$LIMIT"
start 5
wait_until "cat 5.log" "ended with 75" "$LIMIT"
kill "$holder"
wait_until "parosctl init" "The cell is ready" "$LIMIT"
journals_work

echo "== what a parosd refuses"
refused "another parosd uses $work/cell/1" --listen "$(socket_of 1)" --data ./cell/1
refused "is not a path in UTF-8" --listen "$(socket_of 1)" --data $'./cell/\xff'
refused "is not an address" --listen 127.0.0.1:0 --data ./cell/6
refused "invalid value" --listen not-an-address --data ./cell/6

echo "== a damaged manifest makes a new machine, and the journals go on"
stop TERM 1
rm cell/1/manifest/*.hint
start 1
wait_until "cat 1.log" "the manifest is damaged.* that it deletes: [1-9]" "$LIMIT"
wait_until "parosctl init" "$(socket_of 1) .*lost its disk" "$LIMIT"
says "$(socket_of 1)  *- .* (new machine, not registered)$" parosctl show acme/orders
journals_work
read_all

echo "== a machine loses its disk: it joins again as a new machine"
# The members must heal between two losses. The new machine does not run the
# replicas and the other tasks with an index of the old one.
says "^  Health  *- Short (" parosctl status
stop KILL 4
rm -r ./cell/4
began=$(now)
start 4
# `status details' says that the address answers once the cell holds the new
# machine there.
says "^  $(socket_of 4)  *answers" parosctl status details
echo "the cell took the new machine $(since "$began") after its start"
# It is the second lost disk, and the first one took the one spare node of each
# journal: the journals go on with three nodes of their grids.
says "^  Health  *- Cannot heal (4 journals cannot change their members)" parosctl status
says "^The cell is available\.$" parosctl status
wrote parosctl write acme/orders "two disks are lost"
parosctl create acme/refunds
parosctl write acme/refunds "on a new disk"
[ "$(parosctl read acme/refunds)" = "on a new disk" ] || fail "the new journal lost its record"
read_all

echo "== SIGTERM ends each parosd with code 0"
# shellcheck disable=SC2086
stop TERM $MACHINES
for n in $MACHINES; do
  [ "$(cat "$n.code")" -eq 0 ] || fail "parosd $n ended with $(cat "$n.code")"
done
refused "the machine moved" --listen "$(socket_of 1)" --data ./cell/2

if grep -n "panicked\|ended with 70" ./*.log; then
  fail "a parosd broke"
fi
echo "parosd starts after a code 75: $(cat ./*.log | grep -c 'ended with 75' || true)"
echo "demo-cell: every step passed"

# shellcheck shell=bash
# The steps of docs/demo.md, and the checks of each one. scripts/demo-cell.sh runs
# them on five processes, and scripts/demo-compose.sh on five containers.
#
# After each step the journal must hold every record, one time. Each wait looks
# again until it sees the text, and fails after LIMIT seconds.
#
# The script that reads this file gives:
#   MACHINES LIMIT         the numbers of the machines, and the limit of a wait
#   parosctl               on PATH, with the cell and PAROS_TIMEOUT=$LIMIT set
#   socket_of N            the address of machine N
#   kill_machines N..      ends them at once, as a crash does
#   start_machine N        starts it again on its disk
#   wipe_machine N         ends it, and starts it on an empty disk

fail() {
  local script=${0##*/}
  echo "${script%.sh}: $*" >&2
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

# says TEXT COMMAND..: COMMAND prints a line that matches TEXT.
says() {
  local text=$1 command
  shift
  printf -v command '%q ' "$@"
  wait_until "$command" "$text" "$LIMIT"
}

# wrote parosctl journal write JOURNAL RECORD: adds one record to the journal.
written=()
wrote() {
  local said place="1 record written, position ${#written[@]} ("
  # One time: a write with no answer can still land, and then a second
  # one writes the record two times.
  said=$("$@") || fail "the write of \`${*: -1}' failed"
  echo "$said"
  [[ "$said" == *": $place"* ]] || fail "the write is at another position"
  written+=("${*: -1}")
}

# The journal holds each record that was written, one time, in order.
read_all() {
  local held
  local wrong="the journal does not give its records"
  held=$(parosctl journal read acme/default/orders) || fail "$wrong"
  [ "$held" = "$(printf '%s\n' "${written[@]}")" ] || fail "$wrong, but: $held"
  echo "the journal holds its ${#written[@]} records"
}

# The controller that answers, in the JSON of `cell status'.
CONTROLLER='"controller":"\([0-9.:]*\)","controller_state":"up"'

# The number of the machine that is the controller.
controller() {
  local at n
  says "$CONTROLLER" parosctl cell status --json
  # The code says whether the cell is available, and the text is there anyway.
  at=$({ parosctl cell status --json || true; } | sed -n "s/.*$CONTROLLER.*/\1/p")
  for n in $MACHINES; do [ "$(socket_of "$n")" != "$at" ] || echo "$n"; done
}

# There is a controller, and it is not machine N.
controller_is_not() {
  local command
  command="parosctl cell status --json | grep -v '\"controller\":\"$(socket_of "$1")\"'"
  wait_until "$command" "$CONTROLLER" "$LIMIT"
}

# The first line of `cell status' for a cell with nothing wrong, and the line of one
# with nothing to heal.
AVAILABLE="^The cell is available\\.$"
HEALTHY="^  Journal health  *- Healthy$"

# A tenant, a journal and its first records.
step_first_record() {
  local began followed
  echo "== a tenant, a journal, a record"
  began=$(now)
  parosctl tenant create acme
  parosctl journal create acme/default/orders
  wrote parosctl journal write acme/default/orders hello
  read_all
  echo "the first record is back $(since "$began") after the creation of the tenant"
  # The input, and a reader that ends when it has every record.
  seq 1 3 | parosctl journal write acme/default/orders || fail "the write of the input failed"
  written+=(1 2 3)
  followed=$(parosctl journal read acme/default/orders --follow --limit 4) || fail "the reader failed"
  [ "$followed" = "$(printf '%s\n' "${written[@]}")" ] || fail "the reader has: $followed"
  says "^acme$" parosctl tenant list
  says "^acme/default/orders$" parosctl journal list acme
  parosctl namespace create acme/billing
  says "^acme/billing$" parosctl namespace list acme
  parosctl journal create acme/billing/orders
  says "$AVAILABLE" parosctl cell status
  says "^$(socket_of 1)  *yes$" parosctl node list
  says "^[0-9a-f]\{16\}  .*$(socket_of 1)" parosctl cell list
  says "^acme/billing/orders$" parosctl journal list acme/billing
  ! parosctl journal list acme/billing | grep -q "acme/default" ||
    fail "\`journal list acme/billing' lists a journal of another namespace"
  # The code of each level is 0 when what it asks about works.
  parosctl universe status || fail "\`universe status' ends with code $?"
  parosctl cell status || fail "\`cell status' ends with code $?"
  parosctl node status "$(socket_of 1)" || fail "\`node status' ends with code $?"
  parosctl tenant status acme || fail "\`tenant status' ends with code $?"
  parosctl namespace status acme/billing || fail "\`namespace status' ends with code $?"
  parosctl journal status acme/default/orders || fail "\`journal status' ends with code $?"
}

# `journal write' is refused from a `journal claim' to the next `release'.
step_claim() {
  local refusal
  echo "== a claimed journal takes no write until its release"
  parosctl journal claim acme/default/orders
  says "^  Writer  *- only the program that claimed it$" parosctl journal status acme/default/orders
  if refusal=$(parosctl journal write acme/default/orders no 2>&1); then
    fail "a write to a claimed journal ended with code 0: $refusal"
  fi
  grep -q "is claimed: these records are not in it" <<<"$refusal" ||
    fail "a claimed journal said: $refusal"
  parosctl journal release acme/default/orders
  says "^  Writer  *- everyone$" parosctl journal status acme/default/orders
  read_all
}

# The control: with these disks the records are gone, so the script fails here.
step_forget() {
  local nodes lost n
  # All five die: a leader that lives still knows every record, and it can answer
  # a read before it stops, or move the journal to its spare.
  echo "== the control: all five die, and two nodes of the journal lose their disks"
  # The next command fails after this time. It is several times what a cell that
  # lost no disk needs to come back from a stop of all five.
  export PAROS_TIMEOUT=60
  # `journal status' names the acceptors now, by row of the grid.
  says "$HEALTHY" parosctl cell status
  # The first acceptor of each row: one whole column of the grid, and no row is
  # left.
  nodes=$(parosctl journal status acme/default/orders |
    sed -n 's/^  Acceptors, grid row [0-9]* *- \([0-9.:]*\), .*/\1/p')
  lost=
  for n in $MACHINES; do
    ! grep -qxF "$(socket_of "$n")" <<<"$nodes" || lost="$lost $n"
  done
  [ "$(wc -w <<<"$lost")" -eq 2 ] || fail "\`journal status' does not name two rows of acceptors: $nodes"
  # shellcheck disable=SC2086
  kill_machines $MACHINES
  for n in $MACHINES; do
    if [[ " $lost " == *" $n "* ]]; then wipe_machine "$n"; else start_machine "$n"; fi
  done
  read_all
}

# The journal goes on.
step_a_machine_dies() {
  local leads other
  echo "== one machine dies: the journal goes on"
  leads=$(controller)
  other=$((leads % 5 + 1))
  kill_machines "$other"
  says "^  $(socket_of "$other")  *(DOWN;" parosctl cell status
  # A role of the journal is on it, or its spare.
  says "$(socket_of "$other") (DOWN)" parosctl journal status acme/default/orders
  wrote parosctl journal write acme/default/orders "one node is dead"
  read_all
  says "because $(socket_of "$other") was lost$" parosctl cell history
  start_machine "$other"
  says "$AVAILABLE" parosctl cell status
}

# Another machine takes its place.
step_the_controller_dies() {
  local began leads
  echo "== the controller dies: another machine takes its place"
  leads=$(controller)
  kill_machines "$leads"
  began=$(now)
  controller_is_not "$leads"
  echo "another machine is the controller $(since "$began") after it died"
  parosctl journal create acme/default/bills
  wrote parosctl journal write acme/default/orders "the controller is dead"
  read_all
  start_machine "$leads"
  says "$AVAILABLE" parosctl cell status
}

# Three of the five machines lose their disks, one after the other: more than the
# spares of a journal at its birth, so the controller must give new ones. Each
# machine joins again as a new one, and the journals are healthy before the next.
step_three_disks_are_lost() {
  local began n
  for n in 4 1 2; do
    echo "== machine $n loses its disk: it joins again as a new machine"
    # The journals must heal between two losses.
    says "$HEALTHY" parosctl cell status
    began=$(now)
    wipe_machine "$n"
    # `cell status' says that the address is up once the cell holds the new
    # machine there.
    says "^  $(socket_of "$n")  *(up;" parosctl cell status
    echo "the cell took the new machine $(since "$began") after the start of the wipe"
    says "$HEALTHY" parosctl cell status
    echo "\`cell status' says healthy $(since "$began") after the start of the wipe"
    says "$AVAILABLE" parosctl cell status
    wrote parosctl journal write acme/default/orders "disk $n is lost"
    read_all
  done
  parosctl journal create acme/default/refunds
  parosctl journal write acme/default/refunds "on a new disk"
  [ "$(parosctl journal read acme/default/refunds)" = "on a new disk" ] || fail "the new journal lost its record"
}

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

# The text of `status', also when its code says that the cell is not available.
status() { parosctl status "$@" || true; }

# The number of the machine that `status' names as the controller.
controller() {
  local at n
  says "^  Controller  *- [0-9][0-9.:]*$" parosctl status
  at=$(status | sed -n 's/^  Controller  *- //p')
  for n in $MACHINES; do [ "$(socket_of "$n")" != "$at" ] || echo "$n"; done
}

# `status' names a controller, and it is not machine N.
controller_is_not() {
  local command="parosctl status | grep '^  Controller  ' | grep -v -- '- $(socket_of "$1")\$'"
  wait_until "$command" "- [0-9][0-9.:]*$" "$LIMIT"
}

# A tenant, a journal and its first records.
step_first_record() {
  local began followed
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
  parosctl status || fail "\`status' of an available cell ends with code $?"
}

# `write' is refused from a `claim' to the next `release'.
step_claim() {
  local refusal
  echo "== a claimed journal takes no write until its release"
  parosctl claim acme/orders
  says "^  Writer  *- whoever claimed it$" parosctl show acme/orders
  if refusal=$(parosctl write acme/orders no 2>&1); then
    fail "a write to a claimed journal ended with code 0: $refusal"
  fi
  grep -q "is claimed: the records are not in it" <<<"$refusal" ||
    fail "a claimed journal said: $refusal"
  parosctl release acme/orders
  says "^  Writer  *- everyone$" parosctl show acme/orders
  read_all
}

# The control: with these disks the records are gone, so the script fails here.
step_forget() {
  local nodes lost n at first now
  # All five die: a leader that lives still knows every record, and it can answer
  # a read before it stops, or move the journal to its spare.
  echo "== the control: all five die, and two nodes of the journal lose their disks"
  # The next command fails after this time. It is several times what a cell that
  # lost no disk needs to come back from a stop of all five.
  export PAROS_TIMEOUT=60
  # The first node of each row: one whole column of the grid, and no row is left.
  nodes=$(parosctl show acme/orders | sed -n 's/^.*row [0-9]*: \([0-9.:]*\),.*/\1/p')
  lost=
  for n in $MACHINES; do
    ! grep -qxF "$(socket_of "$n")" <<<"$nodes" || lost="$lost $n"
  done
  [ "$(wc -w <<<"$lost")" -eq 2 ] || fail "\`show' does not name two rows of nodes: $nodes"
  # `status details' names the members of a journal that is whole.
  says "^  Health  *- Healthy$" parosctl status
  # `show' names the first members. After a move, these two could be in one row.
  at='\([0-9.]*:[0-9]*\)'
  first=$(parosctl show acme/orders | sed -n "s/^.*row [0-9]*: $at, $at\$/\1\n\2/p" | sort)
  now=$(status details | sed -n 's/^  acme\/orders  *healthy  *members \(.*\)   spares.*/\1/p')
  [ "$(tr -d ' ' <<<"$now" | tr , '\n' | sort)" = "$first" ] ||
    fail "the journal moved before the loss: from ${first//$'\n'/, } to $now"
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
  says "$(socket_of "$other") does not answer" parosctl status
  says "$(socket_of "$other")  *- .* (does not answer)$" parosctl show acme/orders
  wrote parosctl write acme/orders "one machine is dead"
  read_all
  start_machine "$other"
  says "^The cell is available\.$" parosctl status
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
  parosctl create acme/bills
  wrote parosctl write acme/orders "the controller is dead"
  read_all
  start_machine "$leads"
  says "^The cell is available\.$" parosctl status
}

# Three of the five machines lose their disks, one after the other: more than the
# spares of a journal at its birth, so the controller must give new ones. Each
# machine joins again as a new one, and the journals are healthy before the next.
step_three_disks_are_lost() {
  local began n
  for n in 4 1 2; do
    echo "== machine $n loses its disk: it joins again as a new machine"
    # The journals must heal between two losses.
    says "^  Health  *- Healthy$" parosctl status
    began=$(now)
    wipe_machine "$n"
    # `status details' says that the address answers once the cell holds the new
    # machine there.
    says "^  $(socket_of "$n")  *answers" parosctl status details
    echo "the cell took the new machine $(since "$began") after the start of the wipe"
    says "^  Health  *- Healthy$" parosctl status
    echo "\`status' says Healthy $(since "$began") after the start of the wipe"
    says "^The cell is available\.$" parosctl status
    wrote parosctl write acme/orders "disk $n is lost"
    read_all
  done
  parosctl create acme/refunds
  parosctl write acme/refunds "on a new disk"
  [ "$(parosctl read acme/refunds)" = "on a new disk" ] || fail "the new journal lost its record"
}

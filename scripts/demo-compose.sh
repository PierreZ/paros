#!/usr/bin/env bash
# The tour of docs/demo.md on the containers of compose.yaml. Each machine has its
# own address there, and the same port.
#
#   scripts/demo-compose.sh
#
# It builds the image and runs a cell of its own, with its own disks, which it
# deletes at the end. No other cell of compose.yaml can run at the same time: they
# have the same addresses. No CI job runs it: run it by hand.
#
# Besides the steps of the page (scripts/lib/demo-steps.sh) it checks that a
# container starts parosd again after the code 75 only, and that a variable with
# a typing error ends it. DEMO_BREAK=forget is the control: all five die, two
# nodes of the journal lose their disks, and the script must fail.
set -euo pipefail
cd "$(dirname "$0")/.."

MACHINES="1 2 3 4 5"
LIMIT=120
# shellcheck source=scripts/lib/demo-steps.sh
. scripts/lib/demo-steps.sh

docker info >/dev/null 2>&1 || fail "Docker does not answer"
# shellcheck disable=SC2046
networks=$(docker network inspect $(docker network ls -q)) || fail "Docker does not list its networks"
if [[ "$networks" == *'"10.213.45.0/24"'* ]]; then
  fail "another cell of compose.yaml is there: \`docker compose down' stops it and keeps its disks"
fi

# The disks have the name of the project, so this never touches another cell.
export COMPOSE_PROJECT_NAME=paros-tour-$$
export COMPOSE_FILE=$PWD/compose.yaml
export COMPOSE_PROGRESS=quiet
work=$(mktemp -d)

finish() {
  local code=$?
  trap - EXIT
  if [ "$code" -ne 0 ]; then
    docker compose logs --tail 50 >&2 || true
    echo "demo-compose: FAILED" >&2
  fi
  docker compose down --volumes --timeout 2 || true
  rm -r "${work:?}"
  exit "$code"
}
trap finish EXIT
trap 'exit 130' INT TERM

socket_of() { echo "10.213.45.1$1:4500"; }
kill_machines() { docker compose kill "${@/#/parosd}"; }
start_machine() { docker compose start "parosd$1"; }
wipe_machine() { scripts/compose.sh wipe "$1" --force >/dev/null; }

# The commands of the page are typed in the shell of the cell.
mkdir "$work/bin"
cat >"$work/bin/parosctl" <<'TEXT'
#!/usr/bin/env bash
exec docker compose exec -T -e PAROS_TIMEOUT shell parosctl "$@"
TEXT
chmod +x "$work/bin/parosctl"
export PATH="$work/bin:$PATH"
export PAROS_TIMEOUT=$LIMIT

echo "== the image, and five containers"
scripts/compose.sh up
drivers=$(docker compose logs --no-log-prefix | grep -c "the runtime is compio on IoUring") || true
[ "$drivers" -eq 5 ] || fail "$drivers machines of 5 say that they run on io_uring"

step_first_record
step_claim
[ "${DEMO_BREAK:-}" != forget ] || step_forget
step_a_machine_dies

# breaks_and_heals WHAT BREAK HEAL: a node of the journal is silent between the
# two commands, which take its container at their `@'.
breaks_and_heals() {
  local node n
  echo "== $1: the journal goes on"
  # The journal is on its acceptors, and `status journal' says which ones.
  says "$HEALTHY" parosctl status cell
  node=$(parosctl status journal acme/default/orders |
    sed -n 's/^  Acceptors, grid row 1  *- \([0-9.:]*\), .*/\1/p')
  n=$(for n in $MACHINES; do [ "$(socket_of "$n")" != "$node" ] || echo "$n"; done)
  [ -n "$n" ] || fail "\`status journal' names no acceptor of the journal"
  ${2//@/parosd$n}
  says "^  $node  *(DOWN;" parosctl status cell
  wrote parosctl journal write acme/default/orders "$1"
  read_all
  ${3//@/parosd$n}
  says "$AVAILABLE" parosctl status cell
}
breaks_and_heals "a frozen machine" "docker compose pause @" "docker compose unpause @"
breaks_and_heals "a cut of the network" \
  "docker compose exec -T @ ip link set eth0 down" \
  "docker compose exec -T @ ip link set eth0 up"

step_the_controller_dies
# The spare node of each journal takes the place of the lost one, and the new
# machine takes the seats of the old one.
step_three_disks_are_lost

echo "== kill of all five, and a start on the same disks"
docker compose kill
began=$(now)
scripts/compose.sh up
read_all
says "$AVAILABLE" parosctl status cell
echo "all five are back after $(since "$began")"

# ends CODE TEXT ARGS..: a container of machine 1, which must end with CODE and
# print TEXT.
ends() {
  local want=$1 text=$2 code=0 printed
  shift 2
  printed=$(timeout "$LIMIT" docker compose run --rm --no-deps -T "$@" 2>&1) || code=$?
  [ "$code" -eq "$want" ] || fail "the container ended with $code, not $want: $printed"
  [[ "$printed" == *"$text"* ]] || fail "the container did not print \`$text': $printed"
}

echo "== a container starts parosd again after the code 75 only"
docker compose down
# A stand-in that ends with the next code of its list.
mkdir "$work/fake"
cat >"$work/fake/parosd" <<'TEXT'
#!/bin/bash
read -r code left <<<"$(</fake/codes)"
echo "$left" >/fake/codes
echo "ends with $code"
exit "$code"
TEXT
chmod +x "$work/fake/parosd"
fake=(-v "$work/fake:/fake" -e PATH=/fake:/bin parosd1)
echo 75 75 70 1 >"$work/fake/codes"
ends 70 $'ends with 75\nends with 75\nends with 70' "${fake[@]}"
ends 1 "ends with 1" "${fake[@]}"

echo "== a variable with a typing error ends the machine"
ends 70 "unknown variable PAROS_CEL" -e PAROS_CEL=x parosd1

echo "== the default profile of Docker blocks io_uring, and the machine says so"
code=0
printed=$(timeout "$LIMIT" docker run --rm --entrypoint parosd paros:local --listen 127.0.0.1:4500 --data /data 2>&1) || code=$?
[ "$code" -eq 70 ] || fail "parosd ended with $code, not 70: $printed"
[[ "$printed" == *"must allow io_uring_setup, io_uring_enter and io_uring_register"* ]] ||
  fail "parosd did not name the calls: $printed"

echo "demo-compose: every step passed"

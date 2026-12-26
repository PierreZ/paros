# shellcheck shell=bash disable=SC2034
# The layer of each crate of the workspace (docs/design/layers.md,
# #1409 (build the layered parosd)). Sourced by `scripts/check-layers.sh` and
# `scripts/check-core-deps.sh`; it runs nothing.
#
# A crate depends only on crates of a strictly lower layer. Layers 0 to 5 are
# pure: no runtime, no I/O, workspace crates only with no feature on, and a
# build for wasm32-unknown-unknown. Layer 6 holds the adapters, the only crates
# that may depend on a crate outside the workspace for what they do. Layer 7
# holds the facade and the client of a cell. Layers 8 and 9 hold the programs:
# parosctl and paros-bench, then parosd, whose example runs parosctl. Layer 10 holds the crates
# that only test or show the others (the walks and the site's wasm tool), and
# layer 11 the walks that run on top of another walk: election-sim and
# replicated-state-machine-sim use the fault levels and the judges of
# journal-sim. Layer 12 holds parosd-sim, which judges the election of a cell
# with the truth of election-sim too.
#
# The table is the one of #1409 with today's crates. A crate of the workspace
# that is not here fails `scripts/check-layers.sh`, and so does a row whose
# crate is gone. The names and the exact table are Open (open point 1 of #1409):
# a rename changes one line.
#
# Layer  Crate
LAYER_TABLE='
0 paros-consensus
0 paros-metrics
1 paros-controller
1 paros-journal-port
2 paros-journal
2 paros-replicated-state-machine
3 paros-control
6 paros-authz-biscuit
6 paros-journal-moonpool
6 paros-metrics-prometheus
6 paros-protocol
7 paros
7 paros-client
8 paros-bench
8 parosctl
9 parosd
10 consensus-sim
10 journal-sim
10 paros-wasm
11 replicated-state-machine-sim
11 election-sim
12 parosd-sim
'

# The highest pure layer.
PURE_TOP=5

# The crates above the pure ones whose library builds for wasm32-unknown-unknown
# too, with no default feature: the facade, and what a cell in the browser runs
# (#2045 (the demo of a cell in the browser)).
BROWSER='
paros
paros-client
paros-journal-moonpool
paros-protocol
parosctl
parosd
'

# The pure crates that may mark fault points (`hint!`, `shard!`, `buggify!`)
# with `moonpool-buggify`, their one crate outside the workspace. moonpool-buggify has no dependency and no runtime, and each of
# its marks does nothing outside a simulation. The core and the controller
# are never buggified: they are not here.
FAULT_MARKS='
paros-journal
'

# The crate that holds the fault marks.
MARKS_CRATE=moonpool-buggify

# Succeeds when the crate may mark fault points.
may_mark() {
  grep -qx -- "$1" <<<"$FAULT_MARKS"
}

# Prints the layer of a crate, or nothing when the crate has no row.
layer_of() {
  awk -v name="$1" 'NF == 2 && $2 == name { print $1 }' <<<"$LAYER_TABLE"
}

# Prints the crates of the layers MIN to MAX, one per line, in table order.
crates_in_layers() {
  awk -v lo="$1" -v hi="$2" 'NF == 2 && $1 >= lo && $1 <= hi { print $2 }' <<<"$LAYER_TABLE"
}

# Prints every crate of the table, one per line.
table_crates() {
  awk 'NF == 2 { print $2 }' <<<"$LAYER_TABLE"
}

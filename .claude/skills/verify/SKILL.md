---
name: verify
description: Check a paros change by running it the way a user or the simulation runs it - the examples of the touched crate, consensus-sim walks, journal-sim levels and seeds, the local cell of parosd, and the website build - from a fresh clone in a cloud session. Use before you say a change is done, before a commit, and when asked to show that a change works.
---

# Verify a change

`scripts/check.sh` proves that the change builds, lints and passes the unit tests of the
pure crates. This skill proves that it does what it claims: run the part that changed,
try one thing that must fail, and put the output in the report or the PR description.

Every command runs in the Nix dev shell. On Claude Code on the web, set Nix up first
(`docs/dev-setup.md`); `scripts/check.sh` also does it. All data is made by the runs
themselves: no step needs a secret, a screen or a network host other than the flake's.

## 1. Run the part that changed

| The change touches | Run |
|---|---|
| `paros-consensus` | `cargo run -p paros-consensus --example single_decree` and `--example grow`; then the walks: `cargo nextest run --release -p consensus-sim` (more seeds: `MOONPOOL_WALK_SEEDS=1500`) |
| a protocol rule | the above, then its simulation judge with the rule (green) and without it (red) |
| `paros-controller` | `cargo run -p paros-controller --example heal` |
| `paros-journal`, `-port`, `-moonpool` | `cargo run -p paros-journal --example journal` and `--example many_writers`; `cargo run -p paros-journal-moonpool --example journal_sim` and `--example journal_tokio`; `cargo run -p paros-journal-port --example calls` |
| `paros-replicated-state-machine` | `cargo run -p paros-replicated-state-machine --example kv` |
| `paros-control`, `paros-protocol`, `paros-client`, `parosctl`, `parosd` | `cargo run -p paros-control --example cell`; `cargo run -p paros-client --example client` and `--example election`; `cargo run -p parosd --example cell`; for a client of a cell, `cargo nextest run --cargo-profile campaigns -p parosd -E 'binary(client)'` (two minutes; the tests with `turns_red` are the clients and machines that break a rule) |
| `journal-sim`, or the journal under faults | one level (seconds per seed): `cargo build --profile campaigns -p journal-sim --bin nightly`, then `target/campaigns/nightly run <level> 50 /tmp/<level>.hits` (levels: calm, reboot, messages, cuts, longdown, wipe, tornwrite, rot, top). The campaigns of CI: `cargo nextest run --cargo-profile campaigns -p journal-sim -E 'binary(paros_journal)'` (about 25 minutes on four cores; leave it to CI unless the change needs it) |
| `parosd-sim`, or the machine under faults | one level (about a minute of one core per seed): `cargo build --profile campaigns -p parosd-sim --bin cell`, then `target/campaigns/cell run <level> 12` (the levels of journal-sim), `target/campaigns/cell waves <level> 4` when the change touches the cell controller (faults that strike a controller that serves, about 95 seconds of one core per seed) and `target/campaigns/cell aimed <level> 4` (an aimed stop of the controller, no timed restarts), `target/campaigns/cell replaces calm 2` when it touches the seats or what a machine keeps on its disk (every first machine loses its disk, about 200 seconds of one core per seed), `target/campaigns/cell beside wipe 4` when it touches the ids of a call or the start of an empty machine (two cells in one run, about 220 seconds of one core per seed), and a machine that breaks a rule, which must turn red: `target/campaigns/cell older-manifest reboot 8` (the format rule), `target/campaigns/cell stops-with-no-fault rot 6` (a restart with no cause), `target/campaigns/cell stops-reading calm 4` (the control journal), `no-diskless reboot 8` and `two-proxy-leaders wipe 24 6` (the tasks without a disk), `two-replicas calm 6` and `replica-formats-again reboot 4` (the replicas), `init-trusts-machines calm 8` and `init-trusts-plan calm 1` (`cell init`), `past-the-edge calm 8 6` and `matchmakers-stay calm 8 4` (the grid; the last number is the machines of the cell), `leads-without-term calm 4`, `leads-late calm 6`, `stops-on-refusal calm 4`, `new-id-on-repeat calm 4`, `registers-unasked calm 4`, `takes-again-at-once calm 8`, `never-settles calm 8`, `never-resigns cuts 8`, `two-records calm 4`, `shares-names calm 4`, `places-too-early top 4 4`, `leaves-declared calm 4`, `never-seats wipe 6`, `passes-over-a-record calm 2` (a record of a newer version), `never-replaces calm 4`, `never-balances calm 4` (the helpers of the cell), `gives-no-spare calm 4 8`, `deletes-former-stores calm 4` and `keeps-moved-tasks calm 2 4` (the tasks of a silent machine), `few-spares calm 12`, `books-lost wipe 6`, `takes-out-too-early calm 4 8`, `never-lets-go calm 4 8`, `never-releases calm 4 8`, `takes-out-matchmaker-too-early calm 6 8`, `deletes-retired-stores calm 4 8` and `retires-nodes calm 2` (the seats), `never-truncates calm 4`, `forgets-a-store calm 2`, `keeps-a-call calm 2`, `hides-the-controller calm 2`, `keeps-a-lead calm 1` and `hides-a-wait calm 2 4` (the numbers of a machine), `truncates-at-once calm 6`, `never-silent calm 8` and `health-trusts-address calm 8` (the cell controller; the last one loses the disk of every first machine in turn; `opens-old` needs every first machine replaced: run the test `a_machine_that_opens_a_journal_as_it_was_turns_red`), `opens-by-name-alone calm 4` and `forgets-the-namespace calm 6` (the namespaces), `serves-any-owner calm 2` and `writes-to-any-owner calm 2` (the tenant `paros`), `serves-any-cell calm 2`, `forgets-the-map calm 2`, `creates-for-any-cell calm 2` and `keeps-its-map calm 2` (two cells in one universe), `names-no-cell wipe 4`, `status-mistakes-the-cell calm 2` and `status-forgets-another-cell calm 2` (two cells), `never-books calm 2` and `lists-an-old-state calm 2` (the judge whole), `stops-after-the-faults calm 2` (a cell that never heals after the last window of faults), `stores-another-value calm 4` and `forgets-a-record calm 4` (the journals of the cell), `appends-again calm 2`, `claims-with-one-id calm 2` and `forgets-the-claim calm 4` (who writes a journal), `init-changes-the-plan calm 2` (the plan), `status-trusts-silence reboot 8`, `status-trusts-address wipe 16`, `status-keeps-controller calm 8`, `status-keeps-members reboot 8`, `status-forgets-lost rot 24`, `status-forgets-roles wipe 4`, `status-keeps-lost-spares wipe 4`, `status-keeps-records calm 4`, `status-miscounts-records calm 6`, `status-mistakes-the-writer calm 2`, `status-mistakes-the-wait calm 2 4` and `status-forgets-the-time calm 2 4` (four machines, so that a journal waits), `status-mixes-namespaces calm 4` and `status-has-no-limit longdown 24` (`parosctl <thing> status`) |
| the load of a node in `parosctl <thing> status` | `target/campaigns/cell run calm 4`, and the breaks that must turn red: `target/campaigns/cell load-of-two-windows calm 2`, `load-says-zero calm 2`, `writes-the-load calm 2`, `status-hides-the-load calm 2` and `status-keeps-the-load calm 2` |
| `replicated-state-machine-sim`, or a member on the journal | one level: `cargo build --profile campaigns -p replicated-state-machine-sim`, then `target/campaigns/campaign run <level> <one\|many> 30` (the levels of `journal-sim`, one writer or many; one minute on four cores); replay a red seed with `campaign replay <level> <one\|many> <seed>`. The planted breaks: `cargo nextest run --cargo-profile campaigns -p replicated-state-machine-sim -E 'binary(campaigns) & test(red)'` |
| the election of `paros-client`, or `election-sim` | one level: `cargo build --profile campaigns -p election-sim`, then `target/campaigns/election-campaign run <level> 30` (30 seconds on four cores); replay a red seed with `election-campaign replay <level> <seed>`. The planted breaks: `cargo nextest run --cargo-profile campaigns -p election-sim -E 'binary(campaigns) & test(red)'` |
| `paros-metrics`, `paros-metrics-prometheus` | `cargo run -p paros-metrics --example record`, `cargo run -p paros-metrics-prometheus --example endpoint`, and `cargo nextest run -p paros-metrics -p paros-metrics-prometheus` (it runs the contract on outputs that break one rule, and the endpoint under scrapers that do harm) |
| the facade `paros` | `cargo run -p paros --example consensus` |
| the feature `cell` of `paros-wasm` | `cargo nextest run --cargo-profile campaigns -p paros-wasm -E 'binary(cell)'` (the tour of a live cell, a minute), `scripts/build-wasm.sh --wasm-only`, then `nix develop .#site --command node scripts/cell-in-chromium.mjs`, which must fail when a reply in `target/tmp/cell-tour-2.jsonl` is changed |
| `website/` or `paros-wasm` | the `update-the-site` skill: `scripts/build-wasm.sh`, then `npm ci && npm run build` in `website/site` (`nix develop .#site`), and the 390 px and 1280 px check |

### Use the local cell

A change that can reach a running cell or the output of `parosctl` also runs on a real one.
This is for the use of paros, not for its correctness: the simulation judges that.

1. `scripts/cell.sh up` builds the checkout, starts five machines and waits until the cell is
   available (five seconds after the build). `scripts/cell.sh shell` gives `parosctl` and
   `cell`. In a script, set `PAROS_UNIVERSE` as `up` prints it.
2. Use the changed part as a person who sees it for the first time: the command, its
   `--help`, a wrong input, and the same command while a machine is gone (`cell kill 2`,
   `cell kill controller`, `cell pause 3`, `cell wipe 4`). Look at `cell ps` and `cell logs`.
3. Criticize it: is each word clear, does an error say what to do next, how long does it
   wait in silence, what is missing? Improve what is small in the same PR, and file an issue
   for the rest.
4. `scripts/cell.sh clean`.

A wrong behaviour that you see is reproduced in `parosd-sim`, with a judge that turns red.

A run prints what it checked: the example's assertions, the walk's seeds and oracles, the
level's red and stalled seeds (the must-reach marks go to the hits file, and `nightly judge`
reads them over all levels). Read that output; a green exit alone shows only that
nothing panicked.

## 2. Try something that must fail

A check that cannot fail proves nothing. Pick the one that fits:

- A fix: take the fix out of the working tree with an edit and keep the test, run the test
  that the PR names as red first, see it fail, then put the fix back.
- A new judge, oracle or probe: break the rule it judges in one line, run, see the judge
  name the break, then restore.
- A refusal (a fence, a ballot check, a bad input): run an example or a unit test that
  sends the input which must be refused.

## 3. Report

Put in the report, for each run: the command, the last lines it printed (the summary, the
seeds, the judges), and the exit code. For the local cell: what you used, what felt wrong, and
what you changed. Name what you did not run and why (for example, a
level that the change does not touch). A red seed is a finding: replay it alone
(`target/campaigns/nightly replay <level> <seed>`, or `MOONPOOL_WALK_SEED=<seed>`), never
run it again until it is green.

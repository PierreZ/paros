# paros

Learning project: the Paxos consensus algorithm in Rust. WIP, not for production.

## ABSOLUTE RULE: no exception in simulation

This rule has no exception. It is more important than every other rule in this file (Pierre,
2026-11-19).

**The goal of simulation is to bend the software enough to trigger its rough edge cases,
without breaking it, so that the work makes progress.**

- **No excuse.** A failure in a simulation run is a finding. Find its cause and fix the code,
  or fix the walk if the walk does a thing that the contract of the code does not permit. Never
  accept the failure.
- **No allow list.** Do not write a list of failures, seeds, messages, probes, oracles, flavors
  or faults that a run may ignore. Do not write a list of probes that a run need not reach.
- **No skip.** An oracle judges every case. Do not skip a case because it is rare, hard or
  "not possible". A case that is not possible fails the oracle. A simulation test never skips
  itself because a tool is missing: it fails. Do not add `#[ignore]` to a simulation test,
  except to a helper that another test runs.
- **No weaker check.** Do not make an oracle less strict, a budget larger, or a fault less
  frequent to make a red run green. Do not turn off a fault because the code does not survive
  it. A probe that a walk does not reach gets a walk move, a flavor or a steer. Only an oracle
  that asks for more than the contract of the code may change, and only to match that contract,
  with Pierre's agreement.
- **No retry.** Do not run a red seed again until it is green.
- **Bend, do not break.** A fault stays inside the contract of the code (for example, the disk
  keeps what an fsync covered). A fault that breaks the contract tests nothing.

If you think that a case needs an exception, stop and ask Pierre. Do not add the exception.

**Where paros is now (2026-11-25).** The repository holds the consensus core and its proofs:
`paros-consensus` (the sans-IO Paxos roles and their tests), the `paros` facade, the TLA+ models of `specs/tla/`, the Paxos and Consensus pages
of the website and their wasm engine. Five removals came before:

- The journal service that sat above the core (`parosd`, `parosctl`, `paros-bench`, the library
  layers, the simulation `paros-sim`) was removed on 2026-11-19. It is at the git tag
  `v0.2.0-alpha.1`, and `docs/archive/v0.2.0-alpha.1/README.md` has one recap per removed crate.
- The journal v1 of design A (`paros-journal`, `paros-journal-io`, `paros-journal-control`,
  `paros-election`, the walks of `journal-sim`, their TLA+ models, the design `docs/journal/`
  and the Journal pages of the site) was removed on 2026-11-24 (Pierre, D6 of
  `docs/archive/journal-design-a/prompt.md`). It wrote consensus again beside the core: a second
  matchmaker, a second leader, a second replica. It is at the git tag `journal-design-a`, and
  `docs/archive/journal-design-a/README.md` lists what it held.
- The pure host of actors `paros-host` and its two TLA+ models (`flight-rule/`,
  `recorded-inputs/`) were removed on 2026-11-25 (Pierre: the layering above the core is
  dropped from the plan). `docs/archive/paros-host/README.md` says what it held and where it is.
- Segments (the `Roll` cut, the chain at the matchmakers, the replica of a segment and the move
  of a segment) were removed on 2026-12-02 (Pierre: one stable core, next paragraph).
  `docs/archive/segments/README.md` says what was removed, and its `04-7-segments.md` was §4.7
  of `docs/architecture/`. The code is at commit `3a02fe0` of main.
- The cooperative leader handoff of DPaxos (`relinquish_to`, `Message::Relinquish`, the models
  `leader-handoff/` and `leader-handoff-elect/`) was removed on 2026-12-02, after the segments.
  `docs/archive/handoff/README.md` says what was removed. The code is at commit `80909f6` of
  main.

Read the recap before you copy an idea back.

**The shrink of the core (Pierre, 2026-12-02).** The goal is one stable version of
`paros-consensus`: Matchmaker Paxos and Compartmentalized Paxos stay, with the retirement
check and the matchmaker set handover; segments, the leader handoff, the tenant id and the TLA+ models with no code left the tree, one pull request each (plan: <https://claude.ai/artifact/TcGjbWc1kWU5VFRzftjTB7>, table
"The work in order"). The tree before the first removal is commit `3a02fe0` of main. The move
of a segment to a new set of machines (the cut of D12 and D13, `Config::segment_replicas`, the
models `segment-move/`, `segment-cut/`, `segment-join/` and `segment-order/`) is removed first,
then the replica of a segment (`bind_segment`, `ReplicaNode::join_segment`, the "sealed" read,
the segments of `specs/tla/compartments/`), then the `Roll`, the chain and the publisher (the
models `segment-roll/`, `multi-paxos-roll/` and the chain of `handover-scalars/`), then the
leader handoff, then the tenant id (#1402 (remove the tenant from the core), 2026-12-03). The
rejoin of a retired node and its incarnations left on 2026-12-08 (bundle M of the paper
alignment, Pierre's choice "no rebooking"): a removed node id is never booked again, and
`specs/tla/retire-fence/` (`Rebook = FALSE`, `no_rebook*`) shows that no reconfiguration then
names a node that a matchmaker holds retired. What the core does not do in v1 is in
`docs/architecture/12-known-limits-v1.md`.

**The order of work.** First, a TLA+ model for every Paxos flavor that `paros-consensus` builds
(single decree, Multi-Paxos, matchmakers, grid quorums, proxy leaders,
replicas, leaderless reads), and a full understanding of each paper. No code is built on a
flavor before its model. Done so far: single decree (`specs/tla/decree/`), plain Multi-Paxos
(`specs/tla/multi-paxos/`: Phase 1 recovery, the allocator frontier, the `Noop` gap fill,
commit and catch-up, restarts; #1185 (rework 1.14)), grid quorums
(`specs/tla/grid/`, run by `reads/`, `multi-paxos/`, `compartments/`, and `proxy-leader/`; #1102 (rework 1.13)), Matchmaker
Paxos (`specs/tla/matchmaker/`: matchmaking, Phase 1 over every configuration of `H_b`, a
reconfiguration as a round change, GC and retirement; #1200 (TLA+ model Matchmaker Paxos)), the
matchmaker set handover (`specs/tla/handover/`: the owner design of #1766, a `Stop` with no
target, the close at f + 1 answers, the first write at a majority, two owners, an owner reboot,
a lost store, the floor and the registrations across the handover; #1097 (rework 1.8), #1767
(owner models); `specs/tla/decree-restart/`: the run id in the decree ballots across a restart
of the owner, #1229 (a stale `Stopped` reply reuses a decree ballot); `specs/tla/handover-chain/`: three generations, clients that reach one member at a time,
and the two fences of the state transfer; `specs/tla/handover-scalars/`: the retirement records
and the effective configuration across a handover; #1230 (rules no check tests)), the batcher, the replica and the read replica (`specs/tla/compartments/`: each write of a
batch gets one range, the walk in slot order, the refold at boot, the read replica's leaderless
read, the held answers of a deposed leader (#1232 (held writes)); #1190 (rework 6.10)), the proxy leader (`specs/tla/proxy-leader/`: a `Commit` only on a
Phase-2 quorum of the configuration that the round's `Accept` carried, a round that moves to
another proxy when its proxy is gone; #1188 (rework 2.9)), leaderless reads
(`specs/tla/reads/`: the read basis of a leadership that won, the fence of a `PreReadAck` on the
promise with the old belief fence as a control, a lagging pool, a lagging reader gated on its promise (#1228 (stale read by a lagging reader)), a restart, a
rebooted node that answers on its durable promise, the leader's `Noop` fill and the read expiry
with their liveness in `specs/tla/reads-live/`, and the read replica with a stale basis in
`specs/tla/read-replica/`; #1016 (model of leaderless reads), #1099 (rework 1.10)), truncation on plain
Multi-Paxos (`specs/tla/truncation/`: the decided `Truncate` and the floor as a fold of the
journal, the floor guard of Phase 1 and the retry of a refused laggard, the trim-point jump that
keeps the promise, the vote watermark over the floor, the faulty entries of CTRL with the
tri-state tally and the repair probe; #1017 (truncation model), #1216 (truncation model, part
2)), truncation across a reconfiguration onto empty stores (`specs/tla/truncation-reconfig/`: the
GC of `node/gc.rs` forgets the old configuration only once a Phase-2 quorum of the new one holds
the prefix up to the election fence, with a control that forgets it at the win and a control
that counts an empty new member; #1218 (truncation model, part 3)), the retries of a write
across a compaction (`specs/tla/truncation-retries/`: a compaction and a trim-point jump land on
a floor that keeps the record that each retry above it reads; #1565 (compact clamp)), the
CheckQuorum window (`specs/tla/check-quorum/`: a leader with no quorum of acks stops within two
windows of its own clock, and the reach checks show that the window is no lease; #1136 (rework
6.7)). The
models of the journal v1 of design A are at the git tag `journal-design-a`. The models of
designs that the core does not build (the Phase-1 bypass `zero-stall/` and `reads-bypass/`, the
registers `cas-register/` and `config-register/`, and the service above the journal:
`journal-ids/`, `takeover/`, `cell-control/`) left the tree on 2026-12-02, when the core was cut
to a stable v1 (Matchmaker and Compartmentalized Paxos); they are at commit 3a02fe0f.
`specs/tla/README.md` lists every flavor with its model. `decree/` and `multi-paxos/` also have an
inductive invariant `Inv`, which TLC checks is kept by every step (`inductive*.cfg`; exhaustive for
the decree, drawn states for Multi-Paxos; #1307 (inductive invariants, then proofs)). Both
`Inv` are also proved with TLAPS at every size (`specs/tla/decree/DecreeProof.tla`,
`specs/tla/multi-paxos/MultiPaxosProof.tla` and the `*Proof.tla` modules it extends,
`scripts/check-proofs.sh` in `nix develop .#proofs`, one `proofs` job for each module in the `TLA`
workflow; LS4, built in the flake, checks the temporal last step; `specs/tla/PROVED.sha256` pins
the proved files, and the `plan` job of the `TLA` workflow fails when one changed and the pin
was not written again;
`specs/tla/README.md`, "Proofs").

**The consensus core must be extremely strong** (Pierre, 2026-11-19). Three judges, all on the
same code: model-based trace checking (each run of the core is checked against its TLA+
model, with moonpool-tla, moonpool #550), deterministic simulation testing (a seed is a run,
faults on, with moonpool-walk, moonpool #554, a seeded random walk over the sans-IO state
machines), and coverage-driven simulation (the seeds are steered toward the branches not yet
reached; model-state coverage is for later, Pierre 2026-11-19). They live in the `consensus-sim`
crate (`crates/sim/consensus-sim/AGENTS.md`). The random walk is there (#1197 (consensus-sim
walks)). Trace checking is there for every walk (#1198 (trace checking), `tests/traces.rs`), and every
trace spec extends a model that TLC checks and defines no step of its own (#1306 (trace specs
extend the checked model)): `decree/`; `node/`, the implementation model of `ColocatedNode` (the
log, matchmaking, the GC and the retirement, grids, the compaction floor and the trim jump, the
faulty entries of CTRL with the tri-state tally, the read replica, the leaderless reads, the
rounds of the proxy leaders and the leadership; #1343 (merge proxy and handoff into the
node model)), which nine trace specs extend; `generations/` (the chain of matchmaker set
handovers); and `batcher/`. `proxy-leader/` stays as a design model with its own checks, the
liveness checks too. Each trace spec names the steps its checked walks must take (a `Noop` gap
fill, a reconfiguration, GC above frontier 0, a compaction that keeps a record, a promise that
reports a faulty record, a node that retires, and more; #1231 (traced walks reach the
rules)). The trace checks are tested too: each trace spec must refuse about 20 named edits of
its recorded walks at the edited event or after it (#1308 (mutate recorded traces),
`trace/mutate.rs`). Coverage-driven simulation is there (#1199, `tests/coverage.rs`): the walks
branch from the runs that reach a new probe or a new edge of the core, and a gate judges every
`probe!` of the core over all the walks. The walks also rot disks, retire nodes,
admit late nodes, hand the matchmaker set over and move stuck rounds (#1225 (walk moves for the
unreached probes)). Every probe of the core is reached in CI, with no list of excused probes
(Pierre, 2026-11-19: no excuses in simulation, no allow lists; each job of the gate has 30 minutes of CI, Pierre 2026-11-20).

**The end goal is `docs/architecture/`**: a multi-tenant journal service with a four-call data
plane (`Write`, `Read`, `Truncate`, `SetLeader`). It is the target picture, not a description
of the code today: most of what it names is at a tag, not in the tree. The journal rules that
design A had moved to `docs/journal/` are to be designed again; each such section of
`docs/architecture/` keeps its heading and says so.

## The goals

Pierre, 2026-11-22. The goals say what paros is for and how it is built; a rule of this file
or of `docs/` is a consequence of one of them (`docs/architecture/01-goal.md` §1.1).

| # | Goal | In short |
|---|---|---|
| 1 | **A journal service for tenants** | Four calls: `Write`, `Read`, `Truncate`, `SetLeader`. A durable, ordered, fenced log. paros owns the log, never the state. |
| 2 | **The cell heals with nobody watching** | After the faults stop, each journal and each set is whole again within one bound, or reports a true reason. |
| 3 | **paros eats its own food** | State is in journals, who acts is an election on a journal, agreement is a Paxos flavor of the core. The control plane gets no call that a tenant does not have. |
| 4 | **One shape at every level** | Universe, cell and tenant are each a control journal, a pure fold and one coordinator. Levels talk only through records. |
| 5 | **The person says what, the system says where** | A person types names and what a journal must survive. The system chooses machines and ids, and refuses what it cannot place. |
| 6 | **Everything can move** | A namespace moves to another cell with no change of protocol, and a cell is rolled out by evacuation. |
| 7 | **Layers that stand alone** | Each layer is a crate that a program that is not paros can use alone. A layer depends only on the layers below it. The core has no tenant. |
| 8 | **Every role is a pure actor** | A deterministic step, persist before send, a refusal is data. I/O is only in adapters. So each layer has its model, its walk and its trace check. |
| 9 | **Proved before built** | No code before its TLA+ model, and no excuse in simulation. |
| 10 | **Everything simulates, and it runs in the browser** | Every layer, and the whole service, runs in the deterministic simulation. The same code compiles to wasm and runs in a browser. |
| 11 | **Easy to operate** | The service operates itself: it heals and it scales with no person in the loop. What a person would do by hand, a component does. Each component has one duty, and offers it as a call. |

The features of the service at the tag stay; its structure changes (goals 7 and 8,
`docs/architecture/04-roles.md` §4.4). When you add a crate, ask: can a program that is not
paros use it alone?

## Who owns the code

This codebase is yours: how it's built is your call, and you'll keep building on it. When you
work in a file, leave it better: merge repeated code, fix the problems you find next to your
change, and delete what your change makes obsolete, in the same PR. Name every change in the PR
description, the small ones too, because the reviewer reads the diff against it.

What paros is for is Pierre's call. A change to the goal, to a recorded decision or to the
order of work is a proposal: write it in the PR or in an issue, and do not merge it on your own.

## Finishing work

Do not stop while you still owe work that was asked for. Carry on with work that does not
depend on an open question. When you meet an ordinary obstacle (an error, a timeout, a busy
proxy, a failing tool, an empty result), diagnose it, then work through it: wait and retry, fix
the request, or use another tool. Stop only when the task needs Pierre's input, or when the
blocker is deliberate (access that was withheld, a rule in this file). Then say plainly what you
found.

A pull request merges on green CI and after a review that is okay. Never merge on red; fix the
red, in the PR or in its own PR. A flaky check is a finding, never a reason to run it again.
These steps need Pierre's go-ahead: a change to the goal or to a recorded design decision, a
merge on red, and a force-push or a delete on a branch you did not create.

**The builder never grades its own code** (Pierre, 2026-11-22). The review before the merge comes
from an independent reviewer: a fresh agent or a person who did not write the change. It gets the
diff, the PR description, the code around the diff and `main`, never the builder's chat or
reasoning. It follows `REVIEW.md` and hunts races, edge cases and broken invariants. An
automatic reviewer uses the builder's model or a cheaper one, never Fable unless Pierre asks.
Fix each finding, or answer it in the PR description.

**The same failure twice stops the loop** (Pierre, 2026-11-22). This rule counts fixes, never
reruns: a red check or a red seed is never run again (the absolute rule, and "A flaky check is a
finding"). When a second fix fails in the same way (the same CI error, the same test, the same
approach), do not try a third time. Stop. Write down what you tried and what each try printed.
Then escalate to Pierre in the PR or the issue. A different approach with a new reason is not a
second try.

## Build, test, gates

These are the commands CI runs (`.github/workflows/rust.yml`), always through Nix (next section):

- `cargo build`
- `cargo nextest run` (CI: `--profile ci`; fall back to `cargo test`)
- `cargo fmt` (CI: `cargo fmt --all -- --check`)
- `cargo clippy --all-targets -- -D warnings`
- `RUSTDOCFLAGS="-D warnings" cargo doc -p paros-consensus --no-deps`
- `scripts/check-module-style.sh`, `scripts/check-core-layers.sh` (and its `--self-test`) and
  `scripts/check-core-deps.sh`
  (the pure crates depend on no runtime, I/O or storage crate; `docs/architecture/04-roles.md` §4.4)
- `scripts/check-public-crates.sh`: the workspace `rust-version` is the toolchain of
  `rust-toolchain.toml` and each published crate inherits it, and the rustdoc of
  `paros-consensus` names no `paros::` path that the facade does not have
- `scripts/check-layers.sh` (the layers of the crates, from the table `scripts/layers.sh`;
  `docs/architecture/04-roles.md` §4.4, "How CI holds the layers"), and
  `scripts/check-layers.sh --wasm`: each pure crate (layers 0 to 5) builds for
  `wasm32-unknown-unknown`
- the two examples: `cargo run -p paros-consensus --example <name>` (`crates/lib/paros-consensus/examples/`),
  and the facade example: `cargo run -p paros --example consensus`
- `scripts/check-examples.sh`: every composing crate has an example, and the `checks` job runs
  each one (the workflow rule "Composing crates have examples" below)
- the doc examples: `cargo test --doc -p paros-consensus` (nextest runs no
  doc test)
- the coverage gate of consensus-sim (`tests/coverage.rs`) in release, with `paros-consensus`
  instrumented by SanitizerCoverage (`RUSTC_WRAPPER=scripts/sancov-rustc.sh`,
  `SANCOV_CRATES=paros_consensus`, `--target-dir target/sancov`). Each CI job has at most 30
  minutes, so two `coverage-shard` jobs walk half of the walks each
  (`COVERAGE_SHARD=i/2`, `COVERAGE_SAVE`), and the `coverage` job judges their union
  (`COVERAGE_FROM`). The `test` job leaves this gate out. The `Coverage nightly` workflow runs it again every night on new
  seeds (`MOONPOOL_WALK_FROM` moves with the date).
- the edits of recorded traces (#1308 (mutate recorded traces)), in release in the
  two `trace-edits` jobs: `cargo nextest run --release -p consensus-sim --test traces -E "$EDITS"
  --partition count:i/2`.
- the other trace checks of consensus-sim (TLC on each walk), in debug in the
  two `traces` jobs of `rust.yml` (`refusals`: the `tlc_refuses_*` tests of consensus-sim;
  `rest`: the others). The `test` job leaves every trace check and the coverage gate out. The
  sets are nextest filters in the `env` of `rust.yml` (`COVERAGE`, `TRACES`, `EDITS`,
  `REFUSALS`, `CAMPAIGNS`), and every test of the workspace runs in exactly one job.
- the campaigns of journal-sim (`tests/paros_journal.rs`, many seeds of the whole journal
  at each fault level), in the `journal-sim` job of `rust.yml`, built in the `campaigns`
  profile of `Cargo.toml` (release, with debug assertions and overflow checks on); the
  `test` job leaves them out. The `journal-sim nightly` workflow runs many new seeds of
  each green level every night (the binary `nightly` of journal-sim), and fails on a red
  seed or on an entry of the must-reach list (`crates/sim/journal-sim/src/must_reach.rs`)
  that no seed reached. It records only what failed.
- on a pull request that changes `crates/lib/paros-consensus/src`, the `mutants` job of
  `rust.yml` runs cargo-mutants on the lines the pull request changes
  (`scripts/mutants.sh --in-diff crate.diff`). This is the only mutation testing (Pierre,
  2026-12-10): no nightly run, no full run, no release gate, no mutant of another crate, and
  no mutant against the TLC trace checks. The judge is the tests of `paros-consensus` and of
  `consensus-sim` without the coverage gate and the trace checks, built in the `mutants`
  profile (`.cargo/mutants.toml`). The lines run in shards, one job each
  (`--shard k/n --sharding round-robin`; `scripts/mutants-plan.sh` gives one shard for each
  80 changed lines outside the tests, with at least two shards). A surviving mutant fails
  the pull request: add the test that sees it. Locally, run
  `git diff origin/main -- crates/lib/paros-consensus/src > my.diff` and
  `scripts/mutants.sh --in-diff my.diff`. A timeout counts as caught, and so does a test that
  earlyoom stops when the runner is short of memory. An `exclude_re` entry is only for an edit
  that changes nothing, with its reason.
- wasm gates: `cargo check --target wasm32-unknown-unknown -p paros-consensus`, the same with
  `--no-default-features`, `cargo check -p paros-consensus --features serde`,
  `scripts/check-layers.sh --wasm` (each crate of layers 0 to 5), and
  `cargo check --target wasm32-unknown-unknown -p paros`
- the `wasm` job: `cargo test -p paros-wasm --test paxos_traces`, then
  `git diff --exit-code -- website/site/src/traces`, then `scripts/build-wasm.sh --wasm-only`
- the site (`.github/workflows/pages.yml`, on pull requests that touch the site, `paros-wasm`,
  `paros-consensus`, the knowledge base cards or the Cargo files): `scripts/build-wasm.sh`, the Astro
  build, the link check of the built site (`npm run check-links`) and the browser smoke test
  of its live parts (`nix develop .#site --command npm test`, Playwright and Chromium;
  `website/site/AGENTS.md`, "Tests")
- `scripts/check-tla.sh` in the `tla` shell (`nix develop .#tla --command scripts/check-tla.sh`):
  TLC on the TLA+ models of `specs/tla/` (CI's `TLA` workflow: the folders that the change can break, packed into `spec` jobs of at
  most 15 minutes of measured checks (a larger folder alone, at most 22) by `scripts/ci-plan.py` and `scripts/tla-minutes.txt`, and the trace checks of consensus-sim, in four
  `traces` shards, `--partition count:i/4`, #1340 (the traces job reaches its timeout)).
  The guard mutation of the models (#1311 (mutate spec guards), the weekly `TLA mutants`
  workflow) was removed on 2026-12-07 (Pierre: one run took 243 jobs, and its survivors
  took a thread each week). The invariants and checks that it made the models add stay.
  Do not bring it back without Pierre's go

A pull request that touches only the browser side (`website/**`, `scripts/build-wasm.sh`,
Markdown, `docs/`, `specs/`, the TLA+ scripts) runs only the `wasm` job of `rust.yml`
(`scripts/ci-plan.py rust`); a push to `main` runs everything. A pull request that changes
only files of the journal crates (not their `Cargo.toml`) and Markdown runs no job of the
consensus core: `test` runs only the journal tests, and `traces`, `trace-edits`, the coverage
jobs and `wasm` do not run (Pierre, 2026-12-11; `JOURNAL` in `scripts/ci-plan.py` and in
`rust.yml`). The `traces` jobs of the `TLA`
workflow run only when the `traces` and `trace-edits` jobs of `rust.yml` do not, since those
jobs run the same trace tests. Rust 2024 edition, toolchain pinned in `rust-toolchain.toml` (incl.
`wasm32-unknown-unknown`), clippy pedantic on (`[workspace.lints]`). The whole workspace passes
pedantic with no lint allowed (Pierre, 2026-11-19): fix the code, never add `#[allow(clippy::..)]`.
When a lint is wrong for one item, write `#[expect(clippy::<lint>, reason = "..")]` on that item
and name it in the PR description.

**Releases** (Pierre, 2026-11-21: release-plz back on, publish more often; he decides when).
`release-plz.toml` and `.github/workflows/release-plz.yml`. The public crates are
`paros-consensus`, `paros-controller` and `paros`, at one version (`version_group`), one `v{version}` tag and one
GitHub release. release-plz creates and writes every changelog; none is written by hand.
`consensus-sim`, `paros-wasm` and `paros-authz-biscuit` stay `publish = false`. A push to `main`
opens or updates the release pull request. **The merge of the release pull request publishes**
(Pierre, 2026-12-11: the same behaviour as moonpool; `release_always = false`): the `release`
job runs on every push to `main` and publishes only on the merge of a release pull request.
Only Pierre merges a release pull request; an agent never does.
A new
public crate (for example `parosd`) gets the crates.io metadata, a `version` on
its workspace dependency line, and a `[[package]]` entry in the `paros` group of
`release-plz.toml`, in the PR that creates it. The portability steps of the `checks` job check that the public
crates package and build as crates.io builds them (`cargo publish --dry-run --workspace`).
moonpool comes from crates.io, one version for every moonpool line. A git dependency is
replaced by its `version` there, so a moonpool git pin that needs an API not yet on crates.io
turns that job red and blocks a release until moonpool publishes it.

## Environment & Nix

At the start of a session, run:

    echo "entrypoint=$CLAUDE_CODE_ENTRYPOINT sandboxed=$CLAUDE_CODE_SANDBOXED"

If `CLAUDE_CODE_ENTRYPOINT` starts with `remote` (e.g. `remote`, `remote_mobile`), this is
**Claude Code on the web**. Set up Nix before anything else:

    # The sandbox's third-party APT sources 403, so install from the cached lists first.
    if ! command -v nix-store >/dev/null 2>&1; then
      sudo apt-get install -y nix-bin \
        || { sudo apt-get update; sudo apt-get install -y nix-bin; }
    fi
    # Export in every shell that runs `nix` (or add to ~/.bashrc):
    export NIX_CONFIG="experimental-features = nix-command flakes"
    export NIX_SSL_CERT_FILE=/root/.ccr/ca-bundle.crt

Then use `nix develop`, on the web as locally. Every flake input is fetched over git
(`git+https`), not as a GitHub tarball, because the web session's egress policy refuses GitHub
tarballs (#727 (flake inputs over git)). Keep it that way: a new input never uses `github:`.
In CI, every job sets up Nix with `.github/actions/nix` (never the installer and cache actions
by hand): it also signs git in to github.com for each git input of `flake.lock`, because GitHub
refuses anonymous fetches with 403 when many jobs fetch at once.
Any other value (`cli`, `vscode`) is local: Nix is already set up; use `nix develop` (or direnv).

**Use Nix-provided software for all tooling.** Never run the sandbox's preinstalled binaries
(the `rustup`/`cargo`/`rustc` under `/root/.cargo`), never `apt-get`/`pip install`/`npm -g`/
`brew` (`nix-bin` above is the one exception). Run every command in the dev shell:

    nix develop --command cargo build
    nix develop --command cargo nextest run

Other tools: `nix shell nixpkgs#<tool> -c …`; a missing tool goes into the flake.

## Workflow rules

- **Record what the user decides, in the same session.** A design decision or preference the
  user states (what paros is, how it behaves) goes into `docs/architecture/`, dated and with its issue; a preference about how to work goes into this file. Amend the section it touches, never
  only a chat, a commit message or an issue comment, and correct a recorded decision the user
  later overturns rather than adding a second one.
- **No excuse in simulation, and no allow list**: see the absolute rule at the top of this file.
- **A lesson becomes a rule** (Pierre, 2026-11-22). When a mistake is one that a machine could
  have caught, add the check in the same PR as the fix: a lint, a `scripts/check-*.sh` in CI, a
  test or an oracle, or else a rule in this file. A fix of only the one instance lets the
  mistake come back.
- **A job runs only when it can find something** (Pierre, 2026-11-22: "trigger only the CI
  that's necessary"). GitHub runs at most 40 jobs at a time for the whole account (GitHub Pro),
  so each job that cannot find anything holds back the pull requests behind it. The workspace
  jobs of `.github/workflows/rust.yml` already build and test a new crate: add a job or a step
  only for a check that is new to the crate. A path filter or a plan (`scripts/ci-plan.py`) may
  skip any job, a new one or an existing one, only when it provably runs the job for every
  change of the job's inputs: name the inputs and why they are all of them in the comment of
  the job (a TLA+ folder reads only its files and their symlink targets). A filter that skips a
  job whose inputs changed is a loosened judge (`REVIEW.md`). Put small checks of one kind as
  steps of one job (`checks`), not one job each, and keep each job inside its 30 minutes.
  A new folder of `specs/tla/` gets its line in `scripts/tla-minutes.txt` (the plan fails
  without it). A `spec` job prints the minutes of each folder and warns when a folder is far
  from its line: measure it again and update the line in the same PR as the change that slowed it.
- **Composing crates have examples** (Pierre, 2026-11-21: "I really like examples to review the
  abstraction and dev experience", "Composing crates only"). A composing crate is a library
  crate of `crates/lib/` that depends on another library crate of the workspace: today `paros`
  (the facade) and `paros-journal`; later the moonpool adapter. A user programs against these crates, so each one has runnable examples in
  `examples/` that use its public API as a user would (the facade's examples import `paros::`
  paths only). An example asserts what it shows, so CI runs it as a test: add each new example
  to the examples steps of the `checks` job of `.github/workflows/rust.yml`. A change that reshapes the public API of
  a composing crate updates its examples, or adds one, in the same pull request: the examples are
  how a reviewer judges the abstraction. `scripts/check-examples.sh` fails when a composing crate
  has no example or when CI does not run one. The internal crates (`consensus-sim`,
  `paros-wasm`) need none. `paros-consensus` composes nothing, but its examples
  stay: they are the lessons of each flavor.
- **release-plz writes every changelog** (Pierre, 2026-11-21). Never create or edit a
  `CHANGELOG.md` by hand. release-plz creates each one from the commit messages in the release
  pull request, so the commit message is where a change is described.
- **A flaky check is a finding** (decided on 2026-11-17). A check that is red and then green
  with no change teaches you to run it again in place of a fix. Never run a check again until
  it is green, and never add a retry around it. Find the cause: a bug in the code is fixed with
  a test that is red first, and a bad check is corrected or deleted, with the reason in the
  commit message. No runner has a retry setting (nextest runs each test one time), and that
  stays.
- **Never guess** (Pierre, 2026-11-16). Do not invent a number, a default, a name or a reading
  of a decision. When a fact is missing, find it (the code, the docs, FoundationDB, the
  issue) or ask Pierre. When a sentence is your reading and not a checked fact, say so. In a
  design text, an open point names the step that decides it: in `docs/architecture/` it is an
  entry of §12 (`12-known-limits-v1.md`) that the chapter names, and elsewhere it is marked
  **Open**.
- **Moonpool questions**: read <https://pierrez.github.io/moonpool/llms.html> before its source
  (`moonpool-consultant` agent).
- **Name every issue and PR number** (decided on 2026-10-10): write a short name next to it,
  e.g. "#216 (finish bootstrap)", in chats, comments, PR descriptions and commit messages.
- **A comment states the invariant in the present tense** (decided on 2026-11-15, decision 9 of
  the rework). A comment or a doc comment says what is true of the code now: the rule, why it
  holds, what breaks without it. The story of a change goes in the commit message: the seed
  witness, the commit hash, the date of a decision, the bug that a line fixed and the
  red→green result. A comment may keep one issue number when that issue names a design
  decision. Apply the rule file by file: when you change a file, rewrite the comments of the
  code you touch, and do not sweep the tree in a separate PR.
- **Write documents in ASD-STE100 Simplified Technical English, most of the time** (decided on
  2026-10-09): `docs/`, the site, READMEs, AGENTS.md files, issues and PR descriptions.
  Short sentences, one idea per sentence, active voice, and the same word for the same thing
  every time. Use a paragraph of flowing prose where ideas connect, and bullets for lists of
  separate items. Code identifiers and protocol terms stay as they are. Leave the style when a
  sentence would lose precision. (The hard word counts were dropped on 2026-11-11: newer models
  follow them so closely that the prose gets choppy.)
- **Write for a reader who did not watch you work**: a PR description, an issue, a handoff and
  a final report are read by someone who has not seen your tool calls or the files you opened.
  Put the key points in the first sentences. Do not use a term you made up during the work.
  Say what you found, what you did, how you proved it, and what is next.
- **Quorum everywhere** (Pierre, 2026-11-20, #1257): no step of the journal waits for every
  member of a group (no full broadcast as a FoundationDB TLog commit). A new journal step gets
  a TLA+ check with a control that blocks it one member later (the model of design A,
  `specs/tla/quorum-everywhere/`, is at the git tag `journal-design-a`).
- **When in doubt about safety, use TLA+** (Pierre, 2026-11-20): when you are not sure that a
  rule is safe, or that one rule also covers another case, write a TLA+ check (a check that
  passes with the rule and a control that fails without it). Do not argue it in prose.
- **TLA+ is a thinking tool** (decided on 2026-11-12, #1020 (TLA+ ranked list)): when a
  protocol problem has more than one possible rule, you can write a small TLA+ model to find
  the solution, before you write Rust. Model each candidate rule as a constant, give each a
  control (a check that must find the bug with the rule off), and let TLC select. Put the model
  in `specs/tla/` when its rule ships (`specs/tla/README.md`); a model that only helped you
  think can stay out of the tree, with its result in the issue. A trace that TLC finds becomes a red unit test before the fix.
- **Follow the papers; a change to them needs a TLA+ check** (decided on 2026-11-12, #579
  (zero-stall reconfiguration)): paros builds a protocol as its paper and its reference
  implementation give it. A change to that protocol (a different rule, or a rule that the paper
  does not have) is a proposal. It needs a model in `specs/tla/` before the rule is written in
  `paros-consensus`: a check that passes with the rule, and a control that finds the bug without it.
  A design document names each such change and its check.
- **Keep the knowledge base in step with the protocol** (decided on 2026-10-27, #745): a PR
  that adds or changes a Paxos concept paros uses updates its card in
  `docs/knowledge/concepts/` (a new concept gets its card in the same PR), and the index
  `docs/knowledge/concepts.md`. A card cites a source outside paros, never memory
  (`docs/knowledge/CLAUDE.md`).
- **Organize as you grow**: a module holds one concern; split a file the moment it holds a
  second. Deleting is part of every change: a superseded axis, type, flag or gate goes in the
  PR that supersedes it.
- **One module style** (#722 (three products)): a module with children is `foo.rs` beside
  `foo/`, never `foo/mod.rs`, and no file is included with `#[path]`. The one `mod.rs` is
  `examples/common/mod.rs`, the code that examples share: Cargo builds `examples/common.rs` as
  an example of its own. CI runs `scripts/check-module-style.sh`.

## Architecture

**Sans-IO core, driver outside** (etcd-raft's `RawNode`/`Node` split). `ColocatedNode` in
`paros-consensus` is a pure synchronous state machine: `step`/`tick` in, one `Ready` out,
`advance()`; no I/O, clock, RNG or deps. `ready(&mut self) -> Ready<'_>` holds the unique
borrow, so a second `ready()` before `advance()` is a compile error. Persist-before-send
ordering is documented on `Ready`/`HardState`
(`docs/analysis/go-raft/etcd-raft-sans-io-patterns.md`). The driver that owns the core and
does its I/O was in the removed `paros-roles` (`docs/archive/v0.2.0-alpha.1/paros-roles.md`);
today only the examples, the model checkers and the wasm engine drive the core.

**One file per role; `ColocatedNode` is wiring** (timers, messages, the persist-before-send
batch) and holds **no protocol tally of its own**:

- `acceptor.rs` (+ `acceptor/retention.rs`, the floor-moving ops) — promise, records, floor, CTRL
- `proposer.rs` (+ `proposer/rounds.rs` the standalone Phase-2 tally, `proposer/authority.rs`
  the standing authority) — election, repair probe, recovery
- `replica.rs` — chosen prefix, apply walk, journal fold · `journal/state.rs` — the one
  journal-control state machine, judged at apply
- `quorum_read.rs` — leaderless reads · `collector.rs` — the leader-side GC tally
- `membership/` — `AcceptorConfig`, `MatchmakerSet`, `QuorumSystem`
- `matchmaking.rs` — the candidate's matchmaking phase · `matchmaker.rs` (+ `reconfigurer.rs`)
  — the registry and its generation handover · `decree.rs` — the generic single-decree
  Paxos (`Decree<Id, V>`): the handover's successor, and any one-shot decision of a caller above the core
- `proxy_leader.rs`, `replica_node.rs` — the second and third deployments

Beside the roles, the **foundations**: `types.rs` (the Paxos scalars), `journal/` (what the log
carries), `contract/` (what a driver honors: `Message`, `WriteOp`, `Storage`, `MemStorage`,
`HardState`, `Config`, `Limits`) and `retained.rs`. The three layers point down only
(foundations ← roles ← deployments, #730 (paros-consensus rework)): a role never uses a deployment,
and a deployment never uses another (`scripts/check-core-layers.sh`). Every module is `pub`;
the root re-exports only what a driver loop needs. A deployment takes its `Limits` at
construction and reports its counters in one snapshot (`ColocatedNode::counters`).

The map is `crates/lib/paros-consensus/AGENTS.md`. **A component must not acquire knowledge merely because
the current deployment colocates it**: the proposer builds no message, the acceptor never reads
the chosen prefix, the replica never sees a ballot tally; the caller hands each the data it
needs. **Every quorum question crosses `membership/`**: predicates are phase-split
(`has_phase1_quorum` / `has_phase2_quorum`, cross-intersecting) and no tally compares a count
against a threshold on its own; a new quorum system is a `QuorumSystem` variant, never a tally
rewrite. Policies are explicit types, never flags.


**Paper names are the vocabulary**: a role keeps the name of Compartmentalized Paxos (proxy
leader, acceptor grid, replica, leaderless read, batcher, unbatcher) or Matchmaker Paxos
(matchmaker, matchmaking) in the code and the docs.

## Plain Multi-Paxos is a shape of the core, not of the service

Multi-Paxos without matchmakers — a fixed membership read once from storage — is a permanent
shape of `paros-consensus`, a library shape, not a transitional state (the journal of the target
design always has matchmakers, decided on 2026-11-16, decision 15). Before touching
`on_check_leader`, `Election`, `HardState` or the role map:

- The static case is the **`None` arm of the same state machine**: never a cargo feature, never
  conditional compilation (`serde`, `tracing` and `assertions` are paros-consensus's only features, all observation-only).
- No matchmaker message, no `HardState` field and no extra round trip enters the plain path;
  `ColocatedNode` never steps a matchmaker message. Removing every opt-in feature must leave the
  plain program's behaviour unchanged.
- A reconfiguration request on a deployment without matchmakers is **refused**, never honored.
- The quorum systems are the majority and the grid (flexible quorums are deleted, decision 27,
  step 0.12 of the rework). Grids, matchmakers, proxies and replicas are **configuration data**,
  never implied by code being present. The core knows no tenant (Pierre, 2026-11-22; #1402
  (remove the tenant from the core)): a `Config` names one `JournalId`, and a crate that wraps
  the core and serves many owners adds the owner to its own key. Under that id the plain
  deployment exchanges the same messages and persists the same scalars.

**The core is a library for everyone** (decided by Pierre on 2026-11-20,
`docs/architecture/04-roles.md` §4.3). `paros-consensus` stays usable by other people for plain
Multi-Paxos, single-decree Paxos and every flavor it already builds. What paros needs comes from
optional behaviour and software composition, never from a service concept inside the core (no
cell, no tenant policy, no `cell init`; #1264 (remove the cell from paros-consensus)). A paros
need that composition cannot meet is a new optional behaviour, with the plain arm unchanged.

**No runtime or storage dependency** (Pierre, 2026-11-21, `docs/architecture/04-roles.md` §4.4). A
program uses paros by implementing its traits (storage, transport, clock). The pure crates
(`paros-consensus`, and the crates to come)
depend on no async runtime (tokio, compio, smol), no storage engine and no network or file crate,
and their traits require no `Send` or executor. With no feature on, a pure crate depends on
workspace crates only; its features only observe (`serde`, `tracing`, `assertions`). A crate that
does I/O is an adapter of its own (a moonpool adapter, to come), behind a facade feature that is off
by default. `scripts/check-core-deps.sh` enforces it in CI. Its pure crates are layers 0 to 5 of
the layer table `scripts/layers.sh`: a new crate gets its row in the pull request that creates it
(`scripts/check-layers.sh` fails on a crate with no row, on a dependency that points up or
sideways, on the identifier of a higher crate in `src/`, and on a fault switch in a pure crate).

## Matchmaking, reconfiguration, GC, generations

- **Matchmaking, then Phase 1.** A candidate registers `(b, C_b)` at a matchmaker quorum before
  any `Prepare`; histories are unioned above the **maximum** watermark into `H_b`. Phase 1 needs
  a promise quorum of **every** configuration in `H_b` — never `quorum(union)` — and Phase 2
  addresses `C_b` alone. A refusal counts as no answer (MMP §3.2, f + 1 `MatchB`; #1677 (wait
  for f + 1 MatchB)): the campaign ends only once the matchmakers that did not refuse cannot make
  a quorum, or at once when the refusal names a later matchmaker set. A membership probe counts
  a refusal the same way, so a member that lags behind the set never holds a probe back. A
  refusal raises the round floor at once. A slow campaign is re-asked on election timeouts, never abandoned by the clock.
- **A belief is not a fact.** A registration is a belief (an ordinary campaign) or a
  reconfiguration; the **effective configuration** is the highest-ballot reconfiguration the
  matchmakers report: a candidate takes the maximum over the answers it heard, and a handover's
  `close_stop` the maximum over its stop quorum, so a reconfiguration that only a minority
  holds can become effective. A campaign whose histories name another abandons, adopts it and re-campaigns
  (`MatchStep::StaleConfiguration`), unless it sits at or below a leadership the node knows won
  (the probe floor, #278: a minority held it); beliefs never trigger that.
- **The stored configuration** (#1777 (campaign with the stored configuration), MMP §4.2: the
  configuration of a campaign comes from outside). A node stores the last configuration it
  heard or that the operator ordered (`WriteOp::StoredConfig`, `Storage::stored_config`,
  `ColocatedNode::order_configuration`), and a boot campaigns with it: no probe, and its
  members join the pool again. Any node of the pool campaigns with its stored configuration,
  a member or not; a node outside it waits two election timeouts, so a member wins first. A
  node whose retirement was checked never campaigns. An order is bound to no ballot, and the
  next configuration the node hears (a beat, a probe) replaces it, so the owner sends it again
  until it is in force. An order that no matchmaker quorum can take is probed again and falls
  back (#1692). Decision: `docs/architecture/04-8-journal-controller.md`, "Who chooses the
  acceptor configuration".
- **Membership probe** (`MembershipProbe`): an incarnation with no stored configuration boots
  believing the bootstrap configuration and asks a matchmaker quorum for the effective one,
  registering nothing, before its first campaign. A node only registers a belief it heard
  or stored. A probe adopts a
  reconfiguration only above what the node knows is in force, the fact its belief matches or
  a leadership it knows won, never a campaign it only promised; a probe that closed with its
  node outside still folds its late answers (#278). A re-ask also asks the matchmaker pool
  outside the believed set; an outsider's answer counts only as a `Generation` refusal that
  names a later set (#858 (boot from the cached registry)). A campaign's re-ask on an election
  timeout does the same, and such a refusal abandons the campaign: a node that heard a belief
  naming it skips the probe and campaigns on its boot-time set, which may be gone for good.
  A retirement check's re-ask under a followed leader asks the members that did not agree and
  every other matchmaker of the pool: a member that never installs (`Inactive` for good) holds
  the check, and only a matchmaker that a handover moved on can name the set in force. A refusal
  at the check's tag that names a later set moves the belief and ends the check; an outsider
  counts only by a `Generation` refusal (#1734 (retire check stalls on an inactive matchmaker)).
- **A reconfiguration is a round change** (`ColocatedNode::reconfigure`): a configuration is bound
  to a ballot and never edited; the leader re-campaigns with `C_new`. **Removed is not shut
  down**: a removed node keeps answering Phase 1 for ballots it took part in (acceptor guards are
  pool-based, never configuration-based).
- **GC**: a configuration is forgotten only once no future leader can need its Phase-1 quorum. A
  floor is **effective only once a matchmaker quorum acked it durably** (`GcStep::Effective`);
  only then are acceptors retirable. Only an applied ack counts (MMP §3.4, f + 1 `GarbageB`): a
  refusal counts for nothing, whatever floor it reports, because a majority of the refuser's
  later generation can still hold a lower floor (`specs/tla/handover-gc/`, #1666 (count only
  applied acks)). A refusal that names a later set teaches it, and the tally starts over there.
  The compaction floor and the GC watermark never wait on
  each other.
- **Retire carries the evidence**: the operator sends the effective watermark and
  `ColocatedNode::may_retire` checks six legs (matchmakers, not a member, not the leader,
  watermark above `last_member_ballot`, belief bound to exactly that watermark, the
  matchmakers' check of the registrations that name the node). The fence
  `last_member_ballot` also covers every campaign the node opened with a configuration naming
  it: the registration stays in the matchmakers' histories whether or not the campaign went on
  (decided on 2026-11-07; witness `3055323747627105565 515957:2164842326828835157` on 2949e4e). A leader's beat carries the floor it made effective
  (`Heartbeat::gc_floor`), and a node whose slot was **released** without a `Retire` keeps
  answering the journal until `may_retire` holds on a floor it heard
  (`ColocatedNode::may_retire_heard`): a released slot is not a retirement. The node reports
  that floor to the journal controller while the matchmakers have not checked it
  (`NodeFeedback::retirement_unchecked`), and rule 6 of `paros-controller` orders its `Retire`
  on it. The heard floor is a floor that a leader made effective, so the retirement on it is
  the `Shutdown` step of `specs/tla/node/`, which needs an effective floor (#1667 (the lingering
  released node)). The fence is durable and covers registrations of other nodes too (decided on
  2026-11-11, #1002 (retire fence gaps), option (b)): the registration fence is a node scalar
  (`WriteOp::RegistrationFence`, read back at boot), and a sixth leg needs every matchmaker
  of the set in force to have agreed, under the node's belief, that no registration at or above
  the floor names it (a membership probe whose answers carry `named` and echo the check's
  floor in `retiring`, so a plain probe's late answer at a tag that a restart drew again is
  no agreement, #1686 (stale probe answer); `check_retirement`, a
  `Retire` refused `unchecked` until then). Each matchmaker that agrees records the node as
  retired, durably, before it answers, and refuses every later registration naming it
  (`MatchRefusal::Retired`, decided on 2026-11-12); the record crosses a handover as a union.
  A candidate drops from `H_b` a configuration that only abandoned ballots registered
  (decided on 2026-11-14, PR #1064 (gone-node gap)): every registration naming it lies strictly
  between the watermark and the ballot, and each ballot's owner promised the candidate with an
  owner testimony (`Promise::won`, the highest ballot it won Phase 1 at, durable as
  `WriteOp::Phase2Opened` before its first `Accept`) below it: a ballot that never won holds no
  vote, a stale campaign that prepared and lost included (`specs/tla/abandoned-ballot/`). The
  candidate sends its `Prepare` to each such owner too, since an owner is often outside every
  configuration of `H_b`, and a promise that only testifies can complete the win.
  A history page keeps each owner's lowest registration of each configuration, so the
  candidate sees every owner (a page that hid one chose two values on the canary).
  **A retirement is final** (Pierre, 2026-12-08, bundle M: "no rebooking"; it replaced the
  rejoin of #1037): a removed node id is never booked again, so placement gives a machine
  that comes back a new id. One exception (Pierre, 2026-12-12, #1711): a node that left,
  restarted and knows of no configuration that names it (`NodeFeedback::named` is zero), and
  that no matchmaker holds retired (`MatchmakerFeedback::retired`), is a spare again, as a
  fresh machine is; a party that knows the node was named never books it (the quiet tail of
  journal-sim books it to prove that it is a usable spare, as a party that does not know
  would; `specs/tla/retire-fence/` checks the exception, `Spare = "rule"`, with the control
  `spare_again_no_tomb`)
  (`docs/architecture/04-8-journal-controller.md`, "What a controller and a node remember"). A check writes a durable `RetireMark { checked }`, and a boot that
  reads it stays checked and asks no matchmaker to take it back; a checked node never
  campaigns (#1777 (campaign with the stored configuration)). `specs/tla/retire-fence/` with
  `Rebook = FALSE` checks that no reconfiguration then names a node that a matchmaker holds
  retired (`NoTombNamed`), and `rebook_refused` is the control. A stale belief can still name
  a retired node; each matchmaker's `Retired` refusal counts as no answer (#1677), and the
  campaign ends once no quorum can take it. The plain path writes and sends nothing new. The operator's half: retire no node a
  reconfiguration it asked for above the floor names, and ask no retirement check of one
  either (rule 6 of `paros-controller`). Two controllers can still do it: a check that fails
  at the one matchmaker that took a reconfiguration naming the node leaves the others holding
  it retired, while that matchmaker reports the reconfiguration as effective. So a node records
  which matchmaker holds which node retired, from each `Retired` refusal and from each probe
  answer, which names the retired nodes of the prober's belief, of the effective configuration
  and of the highest registration (`RetiredHeard`, `MatchOutcome::Probed::retired`: a node
  that only probes registers nothing, so only the probe teaches it); it
  never adopts a configuration that those matchmakers leave with no quorum, and a belief that
  no quorum can take is probed again and falls back, never below a leadership it knows won: to
  an effective configuration a probe answer names, else to the won leadership's configuration,
  else (a restarted node knows none) to the highest registration of either kind an answer names
  (`MatchOutcome::Probed::latest`), else to the bootstrap. A leader refuses a reconfiguration
  onto such a configuration (`ReconfigureRefusal::Retired`). One
  refusal proves nothing: the others may still take the configuration (#1692 (no leader after a
  check of a named node), `retire-takeover/`).
- **Matchmaker sets are generations**: every matchmaking message is fenced by generation, the
  coordinator's `ReconfigureMatchmakers` too (#563: the node refuses an ask whose generation is
  no longer in force, so a re-ask the read left stale never starts a second handover);
  matchmaker quorums are **majorities only**; the handover's decree is the shared `Proposer` +
  `Acceptor` over a one-slot log (no second Paxos kernel). **One owner runs each handover**
  (Pierre, 2026-12-13, #1766 (matchmaker owner design), `specs/tla/handover/`,
  `specs/tla/handover-heal/`): the journal controller, as the `Reconfigurer` role of
  frankenpaxos; a node never starts or finishes a handover by itself, and a GC `Frozen` answer
  only waits. The owner keeps nothing on disk: each run of a `MatchmakerReconfigurer` draws a new
  run id, and its decree ballots carry it (`Ballot { round, node: NodeId(run) }`), so a
  `Stopped` sent to an earlier run that reaches a later one (#1229 (a stale `Stopped` reply
  reuses a decree ballot)) is never of its ballot; the decree opens above the stop quorum's
  maximum decree promise, which only skips rounds the matchmakers refuse. A `Stop` names no
  target: each owner brings its own, and an owner that meets a stopped set finishes it toward
  its own target (a member that holds the set stays, a stuck one gives its place to a spare, or
  stays when no spare runs). The stop closes at the `Stopped` that completes a majority (MMP
  §5). The first write closes at a majority of the target, and the owner keeps the bootstrap in
  memory and sends it to the other members until each one serves the set (a departure from
  the write to every member of frankenpaxos: with it, a stopped set whose target lost a member
  never finishes; `live_every` of `handover/`). Every matchmaker store, spares included,
  holds the identity mark from its creation (`MatchmakerHardState::formatted`), and a store
  with no mark refuses every bootstrap, so a lost store never serves under its id again at
  any generation (#1670 (wiped matchmaker guard); it closed L28). `MatchmakerSet::new` / `AcceptorConfig::new` and their fallible `try_*` forms (for wire
  and operator input) are the only constructors.

Depth: module docs of `matchmaking.rs`, `node/matchmaking.rs`, `node/reconfigure.rs`,
`node/gc.rs` (`may_retire`), `matchmaker.rs`, `matchmaker/reconfigurer.rs`,
`models/handover.rs`; `docs/analysis/consensus/matchmaker-gc-and-generations.md` and
`matchmaker-interaction-verification.md`.

## Protocol invariants to remember

- **Truncation is a Paxos-decided control command** (`Truncate`, proposed by the leader), **fenced
  by the leader uuid like a `Write`** (#228, #241): judged at apply, a stale or foreign caller is
  refused in place; an accepted one raises `first_seq` and every node compacts lazily when its
  walk reaches the slot. paros runs no application and takes no snapshot; record bytes are
  opaque.
- **The leader uuid is the writer fence** (#241): `SetLeader(new, old)` is a compare-and-set,
  `Write` and `Truncate` carry the uuid, and the core's term counter never reaches a data-plane
  reply (a client sees `JournalView`; an operator's `Inspect` shows the term). The journal trusts its clients to draw fresh uuids (decided on
  2026-10-09): a reinstated uuid wins (`docs/architecture/02-data-plane.md`).
- **A trim-point jump** (`Message::TrimmedTo`) recovers a below-floor node: it carries a floor
  and the journal state, no bytes and **no ballot**; the promise never moves.
- **One ballot, one leader**: only the node that a ballot names leads at it, so a leader moves
  only by an election (the cooperative handoff left the core on 2026-12-02,
  `docs/archive/handoff/`).
- **Election gap fill**: a new leader re-proposes every reported slot *and* fills every
  unreported slot below its frontier with a `Noop`, because pipelining can strand a slot no one
  would ever propose again, freezing the chosen prefix cluster-wide.
- **The allocator frontier is durable by construction**: a leader records every round it opens
  (`record_own_round`).

## Assertions, probes, spans

- **`paros-consensus` uses hard `assert!`**, on in release; no `debug_assert!` anywhere. Never assert
  on what a correct peer or client can send (decided on 2026-11-16, decision 30): a correct
  peer can be late, can send a message two times and can restart, and a client can send any
  request; each handler ignores such a message or answers with a result, and puts a limit on
  each size. The transport proves the sender and the bytes (step 1.11 of the rework checks
  it), so a role trusts a peer of its pool.
  A message that breaks a Paxos rule (two commands at one slot and ballot) is a detected safety
  violation: the assertion stays, with a comment that names the rule
  (`docs/architecture/03-8-identifiers-checkpoints-recovery-security.md` §3.11). `ColocatedNode::assert_invariants` runs at
  boot and every public mutating entry; public functions that assert document `# Panics`.
- **Assertions are TigerStyle** (decided on 2026-10-04, #248): in `paros-consensus`, assert preconditions,
  postconditions and invariants; **pair** assertions (check a property where data is written and
  again where it is read back, e.g. at persist and at boot); assert the negative space as well as
  the positive; assert relationships between constants at compile time (`const _: () =
  assert!(..)`); split compound conditions into one assertion each. Every assertion is an
  oracle for free in every test and every future simulation. **An assertion must be able to
  fail** (Pierre, 2026-12-02 and 2026-12-03): an assertion that restates the line above it, or an
  accessor on `&self` that checks again what `assert_invariants` checked at the end of the last
  mutating call, is noise. There is no count of assertions per function and no density floor in
  CI (Pierre, 2026-12-03: the floor blocked the removal of assertions that cannot fail). The trust rule above still holds: what a correct peer or
  client can send is a result, never a panic. Reference: TigerBeetle's `TIGER_STYLE.md`.
- **Coverage probes in `paros-consensus`** (decided on 2026-10-09, #317): a rare protocol branch a
  test or a simulation must reach is a `probe!(reachable, "..")` or `probe!(sometimes, cond, "..")` at the line
  (`paros-consensus/src/probe.rs`, the `assertions` feature, default on, backed by
  `moonpool-assertions`). A probe only observes: no buggify, hint, RNG, clock or knob; with the
  feature off it compiles to nothing. A probe is not an invariant: an impossible state is still
  a hard `assert!`.
- **`paros-consensus` is never buggified**: no RNG, knob or conditional compilation. A rare-but-valid
  decision is exposed as a method with an honest contract (`resend_pending`, `step_down`) and
  perturbed only by a caller that stops calling.
- **Spans**: in `paros-consensus` write `#[cfg_attr(feature = "tracing", tracing::instrument(..))]`.
  Use `skip_all` plus a few cheap `fields` (node id, `from`, `round`, `slot`); entry points at
  `debug`, per-message and per-tick at `trace`; no `ret`/`err`. Spans are for humans only.

Depth: the `changing-paros-consensus` skill.

## Layout

Cargo workspace, every package under `crates/`. Each crate's `AGENTS.md` is its map.

- `crates/lib/paros-consensus` — the sans-IO Paxos roles and `ColocatedNode`; dependency-free with
  `default-features = false`, wasm-safe. Its optional, default-on `assertions` feature (#317)
  adds `moonpool-assertions` for coverage probes only. Its tests, the model checkers
  (`src/models/`), the driver contract (`src/contract/`) and the two examples
  (`examples/`: `single_decree` on `Decree`, and `grow`, which drives the deployments as a driver
  does and grows one journal through every flavor) live in the crate. Its `README.md` is the entry point of a new user.
- `crates/lib/paros-controller` — the journal controller of version 1 (§4.8 of
  `docs/architecture/`): a pure function over the feedback of the deployments of one journal
  (`evaluate`, `View`), layer 1 above `paros-consensus`, out of the core since 2026-12-02 so that
  a change of a rule does not change the consensus core. Its example `heal` walks five rules.
- `crates/lib/paros` — the facade: each layer as a module (`paros::consensus`,
  `paros::controller`). A program depends on `paros` alone. Wasm-safe and provider-free
  with its default features; it is where moonpool's storage and network get bundled, behind a
  feature, once an adapter exists. Its example `consensus` (`examples/`) drives three
  `ColocatedNode`s of plain Multi-Paxos through `paros::` paths alone, persist before send.
- `crates/sim/consensus-sim` — test only: the seeded random walks over the sans-IO roles
  (moonpool-walk), one walk for each Paxos flavor, with safety oracles that share no code with
  the core and a planted mutant that each oracle catches, and the trace check of the walks
  against the TLA+ models with TLC (moonpool-tla), and the coverage gate over every core probe
  (exploration with moonpool-walk, branch coverage with moonpool-explorer's sancov reader). On
  `paros-consensus` only.
- `crates/lib/paros-journal` — the journal as a library (stage 1 of the journal plan),
  layer 2: the tasks of one journal (one plain loop for each role: a node, a matchmaker),
  the handle with the four calls and the calls of an operator that changes the nodes
  and the matchmakers (members, reconfigure, retire, hand the matchmakers over, a call to a
  journal controller), the `shard!`
  declarations of the holders of its data, and the four traits a program implements
  (storage, network, clock, random). Pure: its crates outside the workspace are `moonpool-buggify`,
  for its `hint!` marks (`FAULT_MARKS` of `scripts/layers.sh`), and, behind its
  default feature `assertions`, `moonpool-assertions`, for its `probe!` marks
  (observation only). It also runs the rules
  of `paros-controller` as one more task, the journal controller, which replaces a node
  that stays silent with a spare and is the one owner of the matchmaker set (it runs
  each handover itself, with no disk); a node whose storage holds no identity mark (a wiped
  disk) never runs under its id again. Its example `journal` runs three nodes, two spare
  nodes, three matchmakers, a spare matchmaker, a controller and a handle in memory,
  with a small executor of its own, moves the journal onto a spare node, asks the
  controller to hand the matchmakers over to a set with the spare matchmaker, and heals a wiped node.
- `crates/lib/paros-journal-moonpool` — the moonpool side of the journal, layer 6 (an
  adapter): the network of paros-journal on moonpool-rpc (one protobuf envelope, one
  one-way method for each kind of packet, well-known endpoints, fault points for a repeated
  and a reordered packet), and the clock and random values on the moonpool providers. The
  program owns the moonpool-rpc runtime; one runtime carries many tasks, picked by the name
  after the socket of their address (`ip:port/task`). The storage is one moonpool-journal
  (a bitcask) for each store of a task: a node, the round of its handover, a matchmaker.
  A node keeps its scalars in the metainfo and raises its promise to its highest vote at
  load; a matchmaker keeps its scalars as one record, so a batch stays whole. moonpool
  comes from one git commit (`[patch.crates-io]` of the root `Cargo.toml`) until it
  publishes. Its example `journal_sim` runs one journal on three machines under moonpool-sim.
- `crates/lib/paros-journal-port` — the four calls of a journal as one trait (`Journal`),
  layer 1, and `MemJournal`, a journal in memory that keeps the rules of the calls, for the
  tests and examples of the libraries above. The libraries above a journal depend on this
  trait, never on the handle of `paros-journal` (Pierre, 2026-12-12); the handle implements
  it, and a client of parosd can implement it later.
- `crates/lib/paros-replicated-state-machine` — a state kept on a journal (stage 2 of the journal plan), layer 2:
  a `StateMachine` that the program gives, and a `Member` that follows the journal with
  repeated reads (`sync`), proposes a command and learns its outcome from its own fold, writes
  a checkpoint run and truncates below a run that its fold took, in both writer modes. Its
  example `kv` keeps a key-value state on a `MemJournal`.
- `crates/sim/journal-sim` — test only: the simulation of one journal under moonpool-sim
  (stage 1 of the journal plan): the four calls, a hash-chain workload, an operator that
  moves the journal onto spare nodes, retires the nodes that left and hands the
  matchmakers over to spare matchmakers, the fault levels (from the wipe level, moonpool
  wipes the disk of a process of Paxos nodes, never of a matchmaker, and one or two
  journal controllers heal the journal onto a spare),
  six judges tested on hand-written histories (one of them holds each bad
  input to its exact refusal; `settle` judges that every change of members
  ends after the faults stop), and the runner that starts the tasks of a
  drawn topology and records what they promise, vote and send. The system under test is
  `paros-journal` (`src/under_test.rs`), on the network and the storage of
  `paros-journal-moonpool`, on the simulated disk; it is judged at every level, the
  torn writes and failed disk calls of the storage faults and every family at once (top)
  included: a task whose disk fails stops, and its process crashes and restarts. The judges and the
  operations share no code with it. A pull request that changes only journal crates runs
  no job of the consensus core (`JOURNAL` in `scripts/ci-plan.py`).
- `crates/support/paros-wasm` — the site's wasm tools (#540): feature `paxos`, the engine of the
  step-through diagrams of the Paxos pages (#811), on `paros-consensus` only.
- `crates/support/paros-authz-biscuit` — Biscuit tokens (#245 (Biscuit tokens)): root keys,
  offline mint and derive, and the verifier of a request with one Datalog policy. It stands
  alone: no other paros crate, no runtime, and no crate of the workspace uses it yet. It came
  back from the tag without its adapter to the old frontend. It does not build for wasm32, so
  it stays out of the facade.

Elsewhere: `specs/tla/` (the TLA+ models; `specs/tla/README.md`; `specs/tla/experiments/`
is where the models that compare candidate designs before Pierre decides go; none is open now), `website/site/` (the website,
Astro, one style for every page; `website/site/AGENTS.md`, the `update-the-site` skill),
`website/shared/` (the design system: tokens, fonts, logo), `scripts/build-wasm.sh` (builds the
wasm bundle and stages it for the site), `docs/architecture/` (the target design of the service), `docs/knowledge/`
(the Paxos knowledge base: one card per concept paros uses, #745), `docs/analysis/` (design
notes), `docs/references/` (papers and source references; `docs/references/CLAUDE.md` indexes
them, with the shared-log prior art of the journal design: Delos, Northguard, LazyLog,
SpecLog), `docs/archive/` (`v0.2.0-alpha.1/`: the recaps of the removed crates; `journal-design-a/`: what
the second removal took, and the prompt of the work now; `paros-host/`: the host of actors, removed on 2026-11-25), `scripts/` (`build-wasm.sh`, `check-module-style.sh`,
`check-core-layers.sh`, `check-core-deps.sh`, `check-layers.sh` and its table `layers.sh`, `check-examples.sh`, `check-tla.sh`, `mutants.sh` and `mutants-plan.sh`, `sancov-rustc.sh`), `REVIEW.md` (what a reviewer checks for each kind of
diff), `.claude/skills/` and `.claude/agents/`.

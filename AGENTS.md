# paros

paros is a Rust implementation of Paxos flavors as their papers give them, and a journal on
top of them. It is a learning project, not for production.

The goal now: make the consensus core as faithful as possible to the Matchmaker Paxos and
Compartmentalized Paxos papers, and make the journal better (fault tolerance, no excuse in
simulation, many writers). Beside it, build the parosd MVP: one cell that heals itself, in
simulation first (<https://github.com/PierreZ/paros/milestone/1>). The milestone is its whole
scope. It includes the election and tenants, only as its issues describe them. After it, paros
stays one cell in one universe, and is prepared for many cells (`docs/design/universe.md`), in
the order of <https://github.com/PierreZ/paros/issues/1409>. The frontend, a second cell in one
universe and the move of a namespace are parked: do not start them unless Pierre asks.

## ABSOLUTE RULE: no exception in simulation

This rule has no exception. It is more important than every other rule in this file.

**The goal of simulation is to bend the software enough to trigger its rough edge cases,
without breaking it, so that the work makes progress.**

- **No excuse.** A failure in a simulation run is a finding. Find its cause and fix the code,
  or fix the walk if the walk does a thing that the contract of the code does not permit.
  Never accept the failure.
- **No allow list.** Do not write a list of failures, seeds, messages, probes, oracles,
  flavors or faults that a run may ignore, or a list of probes that a run need not reach.
- **No skip.** An oracle judges every case. A case that is "not possible" fails the oracle. A
  simulation test never skips itself because a tool is missing: it fails. Do not add
  `#[ignore]` to a simulation test, except to a helper that another test runs.
- **No weaker check.** Do not make an oracle less strict, a budget larger, or a fault less
  frequent to make a red run green. Do not turn off a fault because the code does not survive
  it. A probe that a walk does not reach gets a walk move, a flavor or a steer. Only an
  oracle that asks for more than the contract of the code may change, and only to match that
  contract, with Pierre's agreement.
- **No retry.** Do not run a red seed again until it is green. A flaky check is a finding.
- **Bend, do not break.** A fault stays inside the contract of the code (for example, the disk
  keeps what an fsync covered). Faults sit near the limit of what the system can heal, never
  past it. After the faults stop, the system converges to a stable state.
- **No longer wait.** Do not make a timeout longer to make a red run green, and do not
  propose it. A test waits for the healthy state, with one far limit that means "never
  converges".
- **No lost data.** No judge accepts the loss of a record that a client got an answer for.
- **No tuned seed.** A test or a control never depends on one seed, or on a seed chosen to
  pass.
- **A workload finishes its work.** It waits and tries again until each operation is done.
  The check then runs with the faults off and expects a healthy system.

If you think that a case needs an exception, stop and ask Pierre. Do not add the exception.

## How to work

- **You own the code.** When you work in a file, leave it better: merge repeated code, fix
  the problems next to your change, and delete what your change makes obsolete, in the same
  PR. Name every change in the PR description.
- **What paros is for is Pierre's call.** A change to the goal, to a design decision or to
  the order of work is a proposal: write it in the PR or an issue, and do not merge it alone.
- **Finish the work.** Work through ordinary obstacles (an error, a timeout, a failing tool).
  Stop only when the task needs Pierre, or the blocker is deliberate. Then say what you found.
- **Never merge on red.** A PR merges on green CI and after an okay review. Fix the red in
  the PR or in its own PR. On `main` one set of campaigns runs at a time: a `campaigns`
  job that GitHub cancelled there before its `build` started is normal and is not a red. A force-push or a delete on a branch you did not create needs
  Pierre's go-ahead.
- **The builder never grades its own code.** An independent reviewer (a fresh agent or a
  person) gets the diff, the PR description and `main`, never the builder's chat. It follows
  `REVIEW.md`. An automatic reviewer never uses Fable unless Pierre asks. Fix each finding,
  or answer it in the PR description.
- **Two equal failures stop the loop.** When a second fix fails in the same way, stop, write
  down what each try printed, and escalate to Pierre. A new approach with a new reason is not
  a second try.
- **A lesson becomes a check.** When a machine could have caught a mistake, add the check (a
  lint, a `scripts/check-*.sh`, a test, an oracle) in the PR that fixes it.
- **Never guess.** Find a missing fact in the code, the papers or the docs, or ask Pierre.
  Mark your reading as your reading.
- **Read the references before a design.** For a protocol: the paper, then frankenpaxos. For
  how a system is run (roles, failure contract, status, placement, command line):
  FoundationDB first, then the best system for the subject. Name what you read in the PR or
  the issue.
- **The simplest design that works.** Each field, argument and mechanism has a use that you
  can name. Remove what has none, in the same PR.
- **Fix the cause.** A faster disk, a larger number or a new special case that hides a
  problem is not a fix. Find why the state can be reached.
- **No compatibility mode.** paros has no user to keep: replace, and do not keep the old
  path or a fallback.
- **A job runs only when it can find something.** CI shares 40 jobs with moonpool. A path
  filter may skip a job only when it provably runs the job for every change of its inputs
  (`scripts/ci-plan.py`); the comment of the job names those inputs. Small checks of one
  kind are steps of the `checks` job. A new crate gets its row in `scripts/layers.sh`.
- **release-plz writes every changelog.** Never edit a `CHANGELOG.md`. Only Pierre merges a
  release PR (`release-plz.toml`). A new public crate gets the crates.io metadata, a
  `version` on its workspace dependency line and a `[[package]]` entry in the `paros` group of
  `release-plz.toml`, in the PR that creates it.

## Done means checked

A change is done when `scripts/check.sh` passes and the `verify` skill has run the part that
changed, with one case that must fail. Put the output of both in the report or the PR
description, because the reader did not watch you work.

- **Use what you built.** The simulation proves that parosd is correct. The local cell
  shows if it is useful and easy to use. Before each PR that can change what a cell does or
  what `parosctl` prints, start one with `scripts/cell.sh up` (or `nix run .#cell`,
  `docs/demo.md`), use the changed part as a person who sees it for the first time, criticize
  it, and improve it. The PR description says what you ran and what you changed after it. A
  wrong behaviour that you see there gets a judge in the simulation that turns red.
- `scripts/check.sh` runs cargo fmt, clippy, the `scripts/check-*` checks, the doc checks and
  the unit tests of the pure crates, in under a minute once built. The `checks` job of CI
  runs the same script.
- In a cloud session the Stop hook (`.claude/hooks/on-stop.sh`) runs `scripts/check.sh` and
  sends you back while it fails, three times at most.
- `.claude/settings.json` denies the commands that cannot be undone (a hard reset, a clean,
  a remote branch delete, `cargo publish`) and edits of the hook and of the settings, because
  they decide what passes. A project thread does not load that file: there, CI and the review
  are the gate.

## Build and test

Use the Nix dev shell for every tool (`nix develop --command ...`), because CI uses
the flake, which pins the toolchain, nextest and every other tool. Never use a package
manager; a missing tool goes in `flake.nix`. On Claude Code on the web, set Nix up first:
`docs/dev-setup.md` (`scripts/check.sh` also does it).

- `cargo nextest run` (the whole suite; `scripts/check.sh` runs only the pure crates' units)
- `cargo clippy --all-targets -- -D warnings`: pedantic is on for the workspace. Never
  `#[allow]`; a wrong lint on one item gets `#[expect(clippy::<lint>, reason = "..")]`.

CI runs more (examples, doc tests, wasm, layers, the Quint models, coverage gate, the trace harness,
mutants of the changed lines, journal campaigns): read `.github/workflows/rust.yml` and
`scripts/ci-plan.py`. A PR that changes only Markdown, `docs/` or `website/site/` starts no
job of `rust.yml` (its `paths-ignore`); the site workflow runs when its paths match. Other
browser-side files run only the `wasm` job of `rust.yml`.

A Markdown file names only paths that exist: `scripts/check-doc-paths.py` (the `docs`
workflow, on every PR) fails on a dead path. Point to a removed file with a link to the commit
that holds it.

## Doctrine

Each line points to the file that owns the detail.

- **Follow the papers.** paros builds a protocol as its paper and reference implementation
  give it, and uses the paper's names (proxy leader, acceptor grid, matchmaker, batcher).
  A change to a protocol merges on green CI, an independent review and a simulation judge,
  with a control without the rule that turns the judge red. Its pull request adds its question
  to #1949 (questions for a model check,
  <https://github.com/PierreZ/paros/issues/1949>). Do not argue safety in prose: show it with the
  judge. A rule that Compartmentalized Paxos does not give gets its entry in
  `docs/design/paper-departures.md`, in the PR that adds it.
- **Sans-IO core.** `paros-consensus` is a pure state machine: no I/O, clock, RNG, buggify or
  runtime. Persist before send. Hard `assert!` only, never on what a correct peer or client
  can send. Probes only observe (`crates/lib/paros-consensus/AGENTS.md`).
- **Same code in production and simulation.** No `Sim*` variant. Code above the core marks
  its fault points with moonpool's `hint!` and inline `buggify!`.
- **Pure crates have no runtime dependency.** The layer table `scripts/layers.sh` and
  `scripts/check-layers.sh` hold the layers; I/O lives only in adapter crates.
- **Composing crates have examples** that a user would write, that assert what they show and
  that CI runs (`scripts/check-examples.sh`). A PR that reshapes the public API of such a
  crate updates its examples.
- **A module holds one concern.** The file layout (`foo.rs` beside `foo/`) is checked by
  `scripts/check-module-style.sh`.
- **Keep the knowledge base in step.** A PR that adds or changes a Paxos concept updates its
  card in `docs/knowledge/concepts/` and the index `docs/knowledge/concepts.md`.
- **Tenants never share a file.** No file on disk holds records of two tenants.
- **Each write names its rule.** The code and the design note say for each write if it needs
  a quorum or every member.
- **paros keeps its own state in paros.** Cell, universe and tenant data live in journals of
  the tenant `paros`, like the data of a user.

## Waits and timers

Each timer is one more way to fail on a slow disk or a slow link. Before you add one, look
for a state to wait for. New code follows these rules; the code that does not follow them yet
is the work of #2373 (one end-of-run check), #2374 (wait audit) and #2378 (timers in one
place).

In the product:

- **A request has no clock of its own.** It waits for an answer, or for the news that the
  peer is dead. A caller that owes an answer to a person (`parosctl`) may hold one limit
  around its whole operation.
- **One failure detector says that a peer is dead**, for every role. Do not add a window of
  silence to a role.
- **A wait counts only silence.** It stands still while the data that it waits for moves. A
  disk or a link that works is not silent.
- **A long delay stays only where a repair is expensive** (a replica with data). A role
  without data is replaced as soon as its machine is dead.
- **A timer lives with the tunables of its crate**, never as a literal at the place of the
  wait. A rule between two timers is a check at start, not a comment.

In a simulation:

- **The end of a run waits for a state.** One budget covers the whole end of the run. It is a
  stall detector: when it ends, the red message names each condition that is not true. A
  later step never gets a new budget.
- **"The state holds" means that it is seen several times in a row.** One miss starts the
  count again. Do not add a new hold time.
- **An allowance of a judge follows a value drawn for the run**, never a fixed number of
  seconds. A new window or allowance in a judge is Pierre's call.

## Where to look

Each crate has its own `AGENTS.md`; read it before you change the crate. What the code does
not show:

- The hand TLA+ models are at commit `301b57d`; a name
  `301b57d:specs/tla/<folder>/` cites one.
- `docs/README.md` is the index of the design notes, the knowledge base and the references.
- `REVIEW.md` is what a reviewer checks.

moonpool questions: read <https://pierrez.github.io/moonpool/llms.html> before its source. A
problem in moonpool is fixed in moonpool, never worked around here (`upstream-to-moonpool`
skill).

## Writing

- Write in ASD-STE100 Simplified Technical English most of the time: short sentences, active
  voice, one word for one thing. Use prose where ideas connect and bullets for separate items.
- Write for a reader who did not watch you work: key points first, no term you made up.
- Name an issue or PR with a short name: "#216 (finish bootstrap)".
- A comment states what is true now, in the present tense. The story of a change (a seed, a
  date, a bug) goes in the commit message. A rule file states only current rules: a decision
  lives in its issue or commit, and a removal leaves no note behind.
- Vocabulary: "cell", never "cluster". Human-visible output uses names; hex ids are for local
  debugging.

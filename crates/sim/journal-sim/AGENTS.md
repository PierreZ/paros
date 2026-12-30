# journal-sim

Test only. The simulation of a journal, or of several on the same machines, under moonpool-sim.
`README.md` explains the judges, the levels and the must-reach list to a reader. The absolute
rule of the root `AGENTS.md` (no exception in simulation) applies to every file here.
`replicated-state-machine-sim` runs its own workload on the levels, the topology and the
journal of this crate.

## Where a change goes

Each module's doc (`//!`) says what it does and why; read it before you change the module.

| Concern | File |
|---|---|
| the calls, the answers, the blocks of the hash chain, the changes of the operator | `src/operation.rs` |
| the event stream of each journal, which the judges read | `src/event.rs` |
| the judges, one file each | `src/judge.rs`, `src/judge/` |
| what the clients and the operator do, and the steps of the quiet tail | `src/workload.rs`, `src/writes.rs` |
| the check of the end of a run, shared with the simulations of the libraries, and what a settled journal is | `src/end.rs`, `src/end/journals.rs` |
| the calls that a careful client never makes | `src/edges.rs` |
| the input classes that a campaign must draw | `src/inputs.rs` |
| the fault levels, the topology of a seed | `src/level.rs`, `src/topology.rs` |
| the runner and its recorder | `src/runner.rs` |
| the campaigns, the must-reach list, the nightly run | `src/campaign.rs`, `src/must_reach.rs`, `src/bin/nightly.rs` |
| the seeds that reached each entry, night after night | `src/night.rs` |
| the longest time of the end of a run, with its seed | `src/longest.rs` |
| the name of each seed while it runs, and the red line of one that never ends | `src/watch.rs` |
| several journals on the same machines | `src/under_test/journals.rs` |
| the system under test: `paros-journal`, its disks, its nemeses, its planted breaks | `src/under_test.rs`, `src/under_test/` |

## Rules

- **Only `src/under_test.rs` and its folder use a paros crate.** The judges and the operations
  have their own types, so a judge cannot agree with a bug because it shares its code.
- **A judge is never made less strict to pass a level.** A new judge gets hand-written
  histories in `tests/judges.rs` or `tests/stores.rs`: a correct one that stays green, and one planted break for
  each rule, red at its event.
- **A planted break of the system turns its judge red** in `tests/paros_journal.rs`
  (`ParosJournal::planted`, `rebooking_wiped`, `losing`, `stale_accepts`, `reports_early`,
  `writer_break`, `crossed`). A new rule that
  a judge holds the journal to gets its planted break.
- **Each journal of a run is judged alone.** State of the program that belongs to one journal
  goes through `event::of_journal`, and a journal that the workload does not judge is red.
- **No fault budget sits below the edge.** moonpool's fault engine decides each reboot, wipe and
  storage fault from what the journal declares (`shard!`, `record!`). Do not add a limit here.
- **The end of a run has one budget** (`end::Budget`). A new step of the quiet tail gets no
  limit of its own, and a new condition gets a name. `Left::advances` is only for work that
  ends on a settled journal: work that can repeat for ever there hides a silence.
- **No test names a seed.** Replay a red seed with `nightly replay <level> <seed>`.
- **A task stops at its first failed write** (`Stop::Disk`), and its process restarts and reads
  only what the disk holds (fsyncgate). `Stop::Broken` fails the seed.
- **A node that lost its store never runs again under its id.** Its machine runs a new node
  under a new id.
- **Each process gets a task**: moonpool draws its victims among all processes, and a fault on
  an idle one tests nothing.
- **A new rare path goes on the must-reach list** and in the table of `README.md`
  (`tests/must_reach.rs` holds the two together). A mark names its whole message.
- A new input class goes in `CLASSES`, and the campaign at the message level must draw it.

## Tests and CI

- `tests/paros_journal.rs` runs the journal at each level, with what each level must show. It
  runs in the `journal-sim` job in the `campaigns` profile (release, with debug assertions and
  overflow checks); the `test` job leaves it out. The `verify` skill has the command for one
  level.
- `tests/end.rs` runs the check of the end of a run on a made-up system.
- `tests/runner.rs` runs the runner on a small stand-in, with no paros crate.
- A pull request that changes only this crate (or Markdown) runs only its tests
  (`scripts/ci-plan.py`, `JOURNAL`). A new journal crate joins `JOURNAL` there and in
  `.github/workflows/rust.yml`, and gets a line in `PAGE_OF` of
  `website/site/src/pages/index.astro` (the site build fails without it).

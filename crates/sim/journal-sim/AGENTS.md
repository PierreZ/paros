# journal-sim

Test only. The simulation of one journal under moonpool-sim (stage 1 of the
journal plan: <https://claude.ai/artifact/MwHhXTvf22h5sRTFfnHhZS>, tab
"Stage 1: the journal").

- `src/operation.rs`: the four calls, their answers, and the block of the
  hash chain (`Block`, `Digest`). The simulation's own types: they copy no
  type of a paros crate, so a judge cannot agree with a bug because it
  shares its code.
- `src/event.rs`: the one event stream and its `Registry`, in the state of
  the iteration, outside the simulated processes, so it survives reboots.
- `src/judge.rs` and `src/judge/`: the four judges (chain, fresh reads,
  fence, votes). Pure state machines over the stream.
- `src/workload.rs`: the workload. The writers write one hash chain
  (Pierre, 2026-12-11): `H = hash(H, b)`, `N + 1`, and an `AppendBlock`
  event with `N` and `H` for each acknowledged block. Swarm testing of the
  kinds of call.
- `src/level.rs`: the fault levels, from no fault family to every family
  (the `buggify!` points of the system under test fire at every level). No disk
  wipe and no process lost for good at any level.
- `src/topology.rs`: the topology that each seed draws: the tasks that
  the system under test draws (`Shape`), the processes that moonpool
  draws, and where each task runs (together, apart, or spread).
- `src/runner.rs`: the runner. It starts the tasks of each process at each
  boot, declares the data of the journal with `shard!`, and gives each
  task a `Recorder`. Thin wrappers around the storage and the network of a
  task call the recorder; the code of the task does not know that it is
  observed. The registry keeps only what a judge reads.
- `src/system.rs`, `src/campaign.rs`: what a system under test gives, and
  the run of many seeds at one level.
- `src/under_test.rs` and `src/under_test/`: the system under test, one
  journal of `paros-journal` (2F + 1 nodes and 2M + 1 matchmakers, drawn),
  run by the runner, with a handle as the client. `recorded.rs` holds the
  wrappers that call the `Recorder`; `stand_in.rs` holds the storage in
  memory, honest at the levels without storage faults, until the storage of
  paros-journal-moonpool exists. The network is paros-journal-moonpool on
  moonpool-rpc: one runtime for each task (at the task's `ip:port`) and one
  for each connection of the workload. The only module that knows a paros
  crate.
- `tests/paros_journal.rs`: the journal at each level without storage
  faults (calm, reboot, messages, cuts, long down), green on drawn
  topologies, with every kind of answer, and at the calm level every kind
  of recorded event.
- `tests/judges.rs`: each judge on hand-written histories: the correct one
  is green, and each planted break is red at its event.
- `tests/runner.rs`: the runner on its own small stand-in: acceptors of single-decree Paxos on the simulated disk
  and network, with the recording wrappers. Green on drawn topologies with
  no fault and with reboots; the planted break "send, then write" turns
  every seed red in the judge of votes.

Rules: the absolute rule of the root `AGENTS.md` (no exception in
simulation). A judge is never made less strict to pass a level. No test
names a seed. The judges and the operations use no paros crate: only
`src/under_test.rs` does.

CI: a pull request that changes only this crate (or Markdown) runs only its
tests, with no job of the consensus core (`scripts/ci-plan.py`, `JOURNAL`).
A new journal crate joins `JOURNAL` there and in `.github/workflows/rust.yml`,
and gets a line in `PAGE_OF` of `website/site/src/pages/index.astro` (the
site build fails without it).

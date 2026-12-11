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
- `src/level.rs`: the fault levels, from no fault to every family. No disk
  wipe and no process lost for good at any level.
- `src/system.rs`, `src/campaign.rs`: what a system under test gives, and
  the run of many seeds at one level.
- `tests/judges.rs`: each judge on hand-written histories: the correct one
  is green, and each planted break is red at its event.

Rules: the absolute rule of the root `AGENTS.md` (no exception in
simulation). A judge is never made less strict to pass a level. No test
names a seed. The crate depends on no paros crate in its judges and
operations.

CI: a pull request that changes only this crate (or Markdown) runs only its
tests, with no job of the consensus core (`scripts/ci-plan.py`, `JOURNAL`).
A new journal crate joins `JOURNAL` there and in `.github/workflows/rust.yml`,
and gets a line in `PAGE_OF` of `website/site/src/pages/index.astro` (the
site build fails without it).

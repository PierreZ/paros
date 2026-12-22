# parosd-sim

Test only. Layer 11 of `scripts/layers.sh`: it uses the fault levels, the
recorders and the judges of journal-sim.

- `src/machine.rs` → the process of a machine: `parosd::run`, and a supervisor
  that crashes the process when it asks for a restart.
- `src/watch.rs` → `Watched`, the `Watch` of a machine: it records what each
  task does. `src/record.rs` → `Record`, outside the machines: the judges of
  the format rule, of one plan, of a lost task and of one id for one disk.
- `src/program.rs` → the workload and the quiet tail. A wait while the faults
  run has a time limit; only the quiet tail asks for progress.
- `src/controller.rs` → the writer of the control journal: the rules of
  paros-control, a `Member` on the journal, and the declaration of a new journal.
- `src/rot.rs` → the fault that ruins the store of one node, at the levels
  with rot.
- `src/ledger.rs` → what the program wrote, and its judge.
- `src/planted.rs` → the breaks that a judge must turn red.
- `src/campaign.rs` + `src/bin/cell.rs` → many seeds at one level.
- `tests/campaigns.rs` → each level and each control. The `journal-sim` job of
  CI runs them, in the `campaigns` profile.

Rules: the root `AGENTS.md`, first its rule on the simulation.

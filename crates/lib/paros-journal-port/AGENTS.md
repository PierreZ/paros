# paros-journal-port

The trait of the four journal calls (Pierre, 2026-12-12: the libraries above
a journal depend on a small trait, not on the handle of paros-journal).
Layer 1 of `scripts/layers.sh`: pure, `paros-consensus` only.

- `src/lib.rs` → `Journal` (write, read, set_leader, truncate; async, no
  `Send` asked), `Written`, `Page`, `CallError` (the refusals of the four
  calls, `TooLarge`, `Unknown`, `Unexpected`), and `WriterMode` re-exported
  from the core. `&J` is a `Journal` when `J` is.
- `src/mem.rs` → `MemJournal` and its `Limits`: the rules of the journal
  state of the core (`paros_consensus::journal::JournalState`, internal to
  the core) written again, judged at each call. Keep it in step with
  `JournalState` when a rule of the core changes. It never answers
  `Unknown`: a test wraps it to lose answers.
- `examples/calls.rs` → the one example, run by the `checks` job.

A change of the trait changes every implementation (the `Handle` of
paros-journal) and every library above (paros-replicated-state-machine) in the same pull
request.

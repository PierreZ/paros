# paros-journal-port

The four calls of a paros journal as one trait: `Journal`, with `write`,
`read`, `set_leader` and `truncate`. A library that runs on a journal
depends on this trait, never on the type of one client:

- `paros-journal`'s `Handle` implements it, and so does `MemJournal`, a
  journal in memory for tests;
- the libraries above (`paros-replicated-state-machine`, and the election
  of `paros-client`) and their simulations run on any of them.

The trait has no call that waits for records: a library that follows the
journal reads again on the clock of its program. The rules of each call
are those of `docs/design/journal-calls.md`.

`mem::MemJournal` is a journal in memory, in one process, that keeps the
rules of the four calls, with write limits. It is for
the tests and the examples of the libraries above; it replicates nothing
and always answers.

The crate is pure (layer 1 of `scripts/layers.sh`): no runtime, no I/O,
and no dependency but `paros-consensus`, for the scalars of a journal.

## Reading order

1. `examples/calls.rs`: the four calls through the trait, with a writer
   that a second writer deposes.
2. `src/lib.rs`: the trait, `Written`, `Page` and `CallError`.
3. `src/mem.rs`: the journal in memory.

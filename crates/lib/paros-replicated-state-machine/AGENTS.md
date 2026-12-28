# paros-replicated-state-machine

A state kept on a journal (step S1 of stage 2 of the journal plan:
<https://claude.ai/artifact/QRgahNHBiDdKCCwMU9Y8U6>). Layer 2 of
`scripts/layers.sh`: pure, no runtime, no clock, no random value. It reaches
a journal only through `paros-journal-port::Journal`; it never depends on
paros-journal.

- `src/machine.rs` → `StateMachine` (`Command`, `Outcome`, `encode`,
  `decode`, `apply`, `checkpoint`, `restore`). `apply` is deterministic and
  refuses as data; `checkpoint` is a function of the state only.
- `src/record.rs` → `Record` (`Command`, `Begin`, `Chunk`, `End`), its bytes
  (`MAGIC`, `VERSION` 0), `run` (the records of a checkpoint run), `rest`
  (those that are left) and `crc32c`. A record that does not decode is data, never a panic:
  `StateMachine::READS_ALL` says if the fold voids it or stops.
- `src/fold.rs` → `Fold` (pure), `Folded`, `FoldError`; the four rules of a
  run are in the module doc. A fold from a floor holds no state until it
  takes the first whole run that covers up to the floor or above.
- `src/pieces.rs` → `Pieces`, the bytes of a run that landed, in any order.
- `src/member.rs` → `Member` (`sync`, `lead`, `propose`, `settle`,
  `checkpoint`, `truncate`), `Tunables`, `Applied`, `Settled`, `Error`. One
  writer: `writer` and `tail`, an `Unsettled` write blocks every other
  write, `lead` and `truncate` until `settle`. Many writers: a command never
  goes again. `checkpoint` keeps its `OpenRun` until the run ends.
- `examples/kv.rs` → the one example, run by the `checks` job.
- `tests/scenarios.rs` → one test for each rule, on `MemJournal` and its
  wrappers (`Lossy` loses writes, truncates
  and their answers, `Busy` cuts a record in before a
  write, `Then` lets another member act just after a write, `Late` lands
  each write after the next read, `Slow` keeps several calls under way).
- `tests/random_calls.rs` → members make random calls in both writer modes,
  and must agree with a new member.

`crates/sim/replicated-state-machine-sim` runs the members in both writer modes on
the whole journal of `journal-sim`, under its fault levels, with judges that
share no code with this crate.

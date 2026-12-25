# paros-replicated-state-machine

A state kept on a paros journal. The program gives a state machine: a pure
function from the records of a journal, in order, to a state
(`StateMachine`). The library gives a member (`Member`), one copy of that
state, which:

- follows the journal with repeated reads (`Member::sync`), on the clock of
  the program: the journal has no call that waits;
- proposes a command by a write, and learns the outcome when its own fold
  reaches the record (`Member::propose`);
- writes a checkpoint run of the state (`Member::checkpoint`), which goes on
  from what landed when an answer is lost, and
  truncates the journal only below a run that its fold took
  (`Member::truncate`);
- starts, when it is new, from the floor of the journal: it restores the
  checkpoint run for the floor, and applies every command above the floor.

This is the base engine of Delos (`propose`, then play the log to that
entry; `sync`, play the log to the tail; an entry with the header of its
layer: `docs/references/papers/delos-log-structured-protocols/`, §3). The
checkpoint is the run of [`docs/architecture/` at 7c5f3ab](https://github.com/PierreZ/paros/tree/7c5f3ab/docs/architecture) §3.9, with the rule of
"The coordination store" in [`docs/architecture/04-roles.md` at 7c5f3ab](https://github.com/PierreZ/paros/blob/7c5f3ab/docs/architecture/04-roles.md): the fold takes
a run at the position it covers, or behind other records (`src/fold.rs`).

The library reaches the journal only through the trait of
`paros-journal-port`, so the handle of `paros-journal`, the journal in
memory of the tests, and a client of parosd later all fit.

## Writer modes

The program chooses how its members write (`WriterMode`). The journal has no such setting: it
takes the writes of one writer while it has a leader, and of every member while it has none.

- **One writer.** A member writes only after it won the journal
  (`Member::lead`, a compare-and-set on the writer it saw). A write with no
  answer is sent again unchanged at the same position (`Member::settle`),
  and the journal answers the copy as a duplicate, so a command applies
  once. When the copy gets no answer either, the member reads the journal to
  learn what became of the write, so a journal that answers each write too
  late does not stop it. A deposed member changes nothing.
- **Many writers.** Every member writes, with no leader. The journal
  deduplicates nothing, so a member never sends a command again; a
  state machine that needs each command once carries its own id in the
  command (the sessions of the coordination store). A record of a checkpoint
  can go again, because the fold voids the copy. The mode of the journal is
  verified in the core and opened in paros-journal in steps S3 and S4 of
  the plan; the member already speaks it.

## Limits

- The program decides when to write a checkpoint; there is no trigger in
  the library.
- With many writers, a run is dropped (`Error::NotTaken`) when too many runs
  for higher positions begin before it ends, or when another program writes
  other bytes under its position. A command before a run or inside it does
  not drop it, and two members that write the run for the same position end it
  together.
- Only the state machine truncates its journal. A journal that another
  client truncated to a position that no run covers stops a new member
  (`Error::Fold`).
- The fold keeps at most four open runs (`OPEN_RUNS`), and puts no bound on
  the bytes of one. A run whose writer stopped keeps its chunks in the memory
  of each member until a run for a higher position is taken, or one run too
  many begins.
- A new member keeps every command from the floor on until the run for the
  floor ends.
- The format of the records is version 0.

## Reading order

1. `examples/kv.rs`: a key-value state on a journal in memory: two members,
   a writer that changes hands, a checkpoint, a truncate, and a new member
   that starts from the checkpoint.
2. `src/machine.rs`: the trait that a program implements.
3. `src/member.rs`: the member and its calls, with the two writer modes.
4. `src/fold.rs`: the fold, pure, and its four rules for a checkpoint run.
5. `src/record.rs`: the records and their bytes.
6. `tests/scenarios.rs`: one test for each rule, on the journal in memory.

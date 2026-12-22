# A state on a journal: propose, then play the log

Group: On the log. Status: written 2026-12-12.

A journal orders records; it keeps no state. A program that needs a replicated state (a
coordinator's view, a key-value table, the tree of a coordination store) runs a deterministic
state machine over the records, in order. Every copy that folds the same records holds the same
state ([PMS §3]). Delos puts this generic logic in a base engine over its shared log: `propose`
appends and then plays the log until that entry, and `sync` plays it to the tail ([LSP §3]).
paros-replicated-state-machine is that engine over the four calls of a paros journal.

## 1. Problem

- Each replicated database writes the same logic again over its log: playback, trim, session
  order, exactly-once ([LSP §2]). Delos split it out of the application ([LSP §3]).
- A state that only a server's memory holds is lost with the server. A state folded from a
  journal is rebuilt by any new member, from the journal alone.
- A journal that only grows cannot be read from the start for ever. The state must be written
  into the journal as a checkpoint, so the prefix below it can go.

## 2. Model

- The journal of paros: four calls, a durable, ordered, fenced log
  (`docs/design/journal-calls.md`). A call can get no answer; it may land later, or
  never.
- The state machine is deterministic: current state + command → output + new state ([PMS §3]).
  It reads no clock and draws no random value.
- No call of the journal waits for records: a member follows the journal by reading again, on
  the clock of its program.

## 3. Roles and state

- **The state machine** (`StateMachine`): a pure `apply` from a command at a position to an
  outcome and a new state, and `checkpoint` / `restore`, a function of the state only.
- **A member** (`Member`): its fold (the state and the next position to fold), the latest view
  of the journal, and with one writer the uuid it holds and the position of its next write. The
  state of a member is a cache: the journal is the only copy that counts.
- **The journal**: every record, each with the header of the crate ([LSP §3]: "An engine adds
  its own header to an entry").

## 4. Normal flow

```mermaid
sequenceDiagram
    participant P as proposer (member)
    participant J as journal
    participant F as follower (member)
    P->>J: write(leader, tail, [command])
    J-->>P: Written { seq }
    P->>J: read(fold.next, max)
    J-->>P: page up to seq
    Note over P: fold reaches seq: the outcome
    F->>J: read(fold.next, max) (sync)
    J-->>F: page and view
    Note over F: same records, same state
```

The proposer learns the outcome from its own fold, never from the journal's answer: "A `propose`
appends and then plays the log until that entry and returns the result" ([LSP §3]).

## 5. Recovery flow

- **A write with no answer.** With one writer, the member sends the same records again at the
  same position (`Member::settle`). The journal answers a copy of a write it took as a duplicate,
  under any writer (`docs/design/journal-calls.md`), so the command applies once. With many
  writers, the journal knows no copy: the member never sends the records again. The program
  proposes the command again, and the state machine applies it once by an id in the command.
- **A new member.** It reads from position 0; a journal that was truncated answers `Truncated`
  with its floor, and the member starts again from the floor, where a checkpoint run begins.
- **A new writer.** `Member::lead` is a compare-and-set on the writer it saw
  ([writer-fence](writer-fence.md)); then it folds every record of the earlier writer.

## 6. Why it is safe

- Same records in the same order, deterministic `apply` ⇒ same state at the same position
  ([PMS §3]).
- A checkpoint run counts only when its `Begin` lands at the position it covers. Each `Chunk`
  and `End` names its run by that position, and a run that begins inside another one drops it. A
  command that lands inside a run (with many writers) applies at its place, and once more to the
  state of the run at its `End` ([`docs/architecture/` at 7c5f3ab](https://github.com/PierreZ/paros/tree/7c5f3ab/docs/architecture) §3.9; the rule `ViewTrue` of the
  coordination store in [`docs/architecture/04-roles.md` at 7c5f3ab](https://github.com/PierreZ/paros/blob/7c5f3ab/docs/architecture/04-roles.md)). So a run never skips a record, with one
  writer or many.
- A truncate goes only to a run that the fold took, so the first record above the floor begins a
  whole run, and a new member gets the whole state.
- A deposed writer changes nothing: the journal refuses its writes and truncates
  ([writer-fence](writer-fence.md)).

## 7. Liveness

- A `sync` reads to the end of the journal at its first read, so it ends under steady writes. When
  it meets a floor, it reads to the end that the refused read named: the run at the floor was whole
  before the truncate, so it ends below that. If it does not, another client truncated the journal,
  and the fold refuses it (`FoldError::NoCheckpointAtFloor`). Only a member that
  reads more slowly than the others truncate goes on from floor to floor.
- With many writers, a checkpoint can starve: a record that lands between the read and the run
  drops the run, and so does a run that covers up to the same position. A command inside the run
  does not. This is an open point of the coordination store (§12, L14).

## 8. Costs

- A proposal: one write and the reads to fold up to it.
- A checkpoint: one run of `2 + ⌈state / chunk⌉` records, in as few writes as the limits of the
  journal allow, then a truncate.

## 9. In paros

- `crates/lib/paros-replicated-state-machine`: `machine.rs` (`StateMachine`), `fold.rs` (`Fold`, the four rules of a
  run), `member.rs` (`Member`: `sync`, `lead`, `propose`, `settle`, `checkpoint`, `truncate`),
  `record.rs` (`Record`, `MAGIC`, `crc32c`).
- `crates/lib/paros-journal-port`: the trait `Journal` of the four calls, which the `Handle` of
  paros-journal implements, and `MemJournal`.
- Judges: `tests/scenarios.rs` of paros-replicated-state-machine on `MemJournal`. `crates/sim/replicated-state-machine-sim` runs members
  in both writer modes on the whole journal under faults, with five judges: agreement, once, fresh,
  contract and converge.
- A state machine on it: the election of `paros-client` (`election/state.rs`), on a journal with
  many writers. `docs/design/cell.md` has its rules, and `crates/sim/election-sim` its judges.
- Divergence from Delos: no LocalStore and no playback cursor on disk. A member keeps its state
  in memory and rebuilds it from the journal, as a stateless coordinator does
  ([`docs/architecture/` at 7c5f3ab](https://github.com/PierreZ/paros/tree/7c5f3ab/docs/architecture) §3.9: local copies of a fold are caches only).
- Divergence: the checkpoint is a run of records in the journal, not a local snapshot
  ([`docs/architecture/` at 7c5f3ab](https://github.com/PierreZ/paros/tree/7c5f3ab/docs/architecture) §3.9, #353 (checkpoints in many slots)).

## 10. Pitfalls

- A record that does not decode is data: the fold voids it, never panics.
- A checkpoint written behind other records would skip them: hence the rule of the `Begin`
  position.
- With many writers, the records of two runs can mix. A `Chunk` that did not name its run let
  one run end on the chunks of another, and the state lost a command (found by the review of
  PR #1754, test `the_records_of_another_run_do_not_complete_the_open_one`).
- A deposed writer gets `Truncated` (judged before the fence) once the new writer truncated
  above its tail; the member treats any refusal that names another writer as deposed.
- A state machine whose `checkpoint` depends on history breaks "restored equals folded".
- With many writers, a write sent again can land two times: the member never sends it again, and a
  state machine whose program proposes again carries its own id (`Ledger::by_id` of the simulation).
- A read from a new member can meet a truncate of another member: the fold then holds no state at
  the end of the read, and `Member::sync` reads on until it took the run at the new floor.

## 11. Relatives

- [writer-fence](writer-fence.md): the fence of the one writer.
- [truncation](truncation.md): how the journal drops the prefix.

## 12. Sources

- [PMS §3]: `docs/references/papers/paxos-made-simple/transcript.md`, "Implementing a State
  Machine".
- [LSP §2–§3]: `docs/references/papers/delos-log-structured-protocols/transcript.md`, "The engine
  API".

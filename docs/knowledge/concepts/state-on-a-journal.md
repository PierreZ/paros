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
  under any writer (`docs/design/journal-calls.md`), so the command applies once. A journal can
  answer each write later than the member waits. So when the copy gets no answer either, the member
  reads at the position. While the member is the writer, its record there says that the write landed,
  and nothing there says that it can still land. After another writer took the journal, nothing there
  says that it never lands, and the same bytes do not say who wrote them (`Error::Found`). `Member::truncate` reads the floor in the same
  way. With many writers, the journal knows no copy: the member never sends the command again. The program
  proposes the command again, and the state machine applies it once by an id in the command.
- **A checkpoint with no answer.** The member calls `Member::checkpoint` again. It reads which
  bytes of its run landed (`Fold::landed`) and writes the rest of the same run, first the bytes
  that it did not send yet. If its fold took the
  run, only the last answer was lost. If the run did not land and still has room among the open ones
  (`Fold::has_room`), its first write can still land: the member writes the same run again, and a
  copy is void. Else the member starts a new run from its state of now.
- **A new member.** It reads from position 0; a journal that was truncated answers `Truncated`
  with its floor, and the member starts again from the floor. A checkpoint run for the floor stands
  above it.
- **A new writer.** `Member::lead` is a compare-and-set on the writer it saw
  ([writer-fence](writer-fence.md)); then it folds every record of the earlier writer.

## 6. Why it is safe

- Same records in the same order, deterministic `apply` ⇒ same state at the same position
  ([PMS §3]).
- A checkpoint run is all the records that name one position `c`, from a `Begin` to an `End`. Its
  state covers every record below `c`. With many writers, other records can land between `c` and
  the `Begin`, and inside the run. A truncate to `c` keeps them, so a new member restores the state
  and then applies every command from `c` on, once. So a run never skips a record.
- Each `Chunk` names the offset of its first byte, and the `End` names the length of the state. The
  bytes of a run count in any order (`src/pieces.rs`), and the first one that lands at a place stays,
  so a copy is void. An `End` counts only when the run holds every byte below that length, and no
  other. The checkpoint is a function of the state only, so two members that write the run
  for one position write the same bytes, and each one can end the run of the other.
- Runs for different positions do not touch each other. Whether a run is whole depends only on its
  own records, and all of them land at `c` or later, so every member decides the same. The
  checkpoint of a member only rises, and a member that holds a state keeps it.
- At most four runs are open at once. One more drops the run for the lowest position, for every
  member that can take that run, because each other `Begin` lands above that position.
- A truncate goes only to the position of a run that the fold took, so that run is above the floor,
  and a new member gets the whole state.
- A deposed writer changes nothing: the journal refuses its writes and truncates
  ([writer-fence](writer-fence.md)).

## 7. Liveness

- A `sync` reads to the end of the journal at its first read, so it ends under steady writes. When
  it meets a floor, it reads to the end that the refused read named: the run for the floor was whole
  before the truncate, so it ends below that. If it does not, another client truncated the journal,
  and the fold refuses it (`FoldError::NoCheckpointAtFloor`). Only a member that
  reads more slowly than the others truncate goes on from floor to floor.
- With many writers, the commands of others do not stop a checkpoint, also when they land before
  each of its records.
- A checkpoint in several writes ends also when every answer is lost: each write that lands moves the
  run on, also when it lands after the next read. A member that writes a new run each time never ends
  one, when each answer comes too late.
- With many writers, a member sends up to eight writes of a run at once, and it reads up to eight
  pages at once. A run of many writes then does not wait for one call after the other. The writes
  land in any order, and no chunk is lost by that. Only the write of the `Begin` goes alone, because a
  chunk before it is void. The run keeps the size of a write that the journal takes, so a later pass
  sends no write that is too large.

## 8. Costs

- A proposal: one write and the reads to fold up to it.
- A checkpoint, when no answer is lost: one run of `2 + ⌈state / chunk⌉` records, in as few writes as the limits of the
  journal allow, then a truncate.

## 9. In paros

- `crates/lib/paros-replicated-state-machine`: `machine.rs` (`StateMachine`), `fold.rs` (`Fold`, the four rules of a
  run), `pieces.rs` (`Pieces`, the bytes of a run that landed), `member.rs` (`Member`: `sync`, `lead`, `propose`, `settle`, `checkpoint`, `truncate`),
  `record.rs` (`Record`, `MAGIC`, `crc32c`).
- `crates/lib/paros-journal-port`: the trait `Journal` of the four calls, which the `Handle` of
  paros-journal implements, and `MemJournal`.
- Judges: `tests/scenarios.rs` of paros-replicated-state-machine on `MemJournal`. `crates/sim/replicated-state-machine-sim` runs members
  with one writer and with many on the whole journal under faults, with five judges: agreement, once, fresh,
  contract and converge.
- A state machine on it: the election of `paros-client` (`election/state.rs`), on a journal with
  many writers. `docs/design/cell.md` has its rules, and `crates/sim/election-sim` its judges.
- Divergence from Delos: no LocalStore and no playback cursor on disk. A member keeps its state
  in memory and rebuilds it from the journal, as a stateless coordinator does
  ([`docs/architecture/` at 7c5f3ab](https://github.com/PierreZ/paros/tree/7c5f3ab/docs/architecture) §3.9: local copies of a fold are caches only).
- Divergence: the checkpoint is a run of records in the journal, not a local snapshot
  ([`docs/architecture/` at 7c5f3ab](https://github.com/PierreZ/paros/tree/7c5f3ab/docs/architecture) §3.9, #353 (checkpoints in many slots)).

## 10. Pitfalls

- A record that does not decode is data: the fold never panics. The state machine says what it
  means (`StateMachine::READS_ALL`): the fold voids it, or it stops there
  (`FoldError::Unreadable`) and does not move. The cell of parosd stops: a member that passes over
  the command of a newer version holds another state than the others. A checkpoint with the right
  checksum that does not restore counts as such a record.
- A new member must keep the commands from the floor on, also the ones before the `Begin`: the run
  does not hold them.
- A run for a position below the floor can still end after the truncate. A new member must not take
  it: the commands between that position and the floor are gone.
- With many writers, the records of two runs can mix, so each `Chunk` and `End` names its run (test
  `two_runs_that_overlap_are_both_whole`).
- A deposed writer gets `Truncated` (judged before the fence) once the new writer truncated
  above its tail; the member treats any refusal that names another writer as deposed.
- A state machine whose `checkpoint` depends on history breaks "restored equals folded". With many
  writers it also spoils the run of another member for the same position.
- With one writer, a deposed member can read past its own tail before it knows. Its run covers up to
  where its state stands, not up to its tail: else a new member applies some commands twice.
- A run that goes on is for the position where it began, which can be far behind the end of the
  journal. A truncate to it keeps every later command.
- With many writers, a command sent again can land two times: the member never sends it again, and a
  state machine whose program proposes again carries its own id (`Ledger::by_id` of the simulation).
- A read from a new member can meet a truncate of another member: the fold then holds no state at
  the end of the read, and `Member::sync` reads on until it took a run.

## 11. Relatives

- [writer-fence](writer-fence.md): the fence of the one writer.
- [truncation](truncation.md): how the journal drops the prefix.

## 12. Sources

- [PMS §3]: `docs/references/papers/paxos-made-simple/transcript.md`, "Implementing a State
  Machine".
- [LSP §2–§3]: `docs/references/papers/delos-log-structured-protocols/transcript.md`, "The engine
  API".

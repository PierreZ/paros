# Truncation, compaction floor and trim-point jump

Group: Storage. Status: verified 2026-10-31.

A log that only grows needs unbounded disk and unbounded recovery time ([PML §5.5]). paros keeps
it finite in three steps. **Truncation** is a Paxos-decided control command, `Truncate`, judged
at apply and fenced by the leader of the journal like a `Write`: it raises
the journal's `first_seq`. Each
node then **compacts** lazily when its apply walk reaches that slot, and raises its **compaction
floor**. A node whose catch-up asks below a peer's floor gets a **trim-point jump**
(`Message::TrimmedTo`): the floor and the journal state, no bytes and **no ballot**.

## 1. Problem

- In [PML §5.5] the application takes snapshots, and the framework truncates the log behind them.
  Each replica decides alone, so the snapshots differ. A laggard that cannot get old records
  fetches a snapshot from another replica.
- [PAR §3.5.1] shows a better shape: the leader puts a `gc` marker in the log, and every node
  collects up to the same index when it applies the marker.
- paros runs no application and takes no snapshot (#186). Record bytes are opaque. So the only
  question is where a journal's retained history starts, and every node must agree on it.

## 2. Model

- The Multi-Paxos log ([multi-paxos-log.md](multi-paxos-log.md) §2), plus the journal state
  machine judged at apply: `first_seq`, `next_seq`, the leader uuid and a term
  (`journal/state.rs`).
- A floor is per node: below it, every slot is chosen and its learned record is gone
  **on this node**. Its vote can stay longer, until the acceptor floor passes it (§3).

## 3. Roles and state

| Role | State | Durable? |
|---|---|---|
| Journal fold (`JournalState`) | `first_seq`, the first retained position | the sealed state rides `WriteOp::Truncate` and `TrimmedTo` |
| Replica | the compaction target: the highest slot a decided truncation lets it drop, kept below every record a retained retry still reads | no, recomputed |
| Learned log | the compaction floor of the node, the learned records above it | yes, the floor in the same commit as the sealed state |
| Acceptor | the acceptor floor (`first_slot`), the votes and faulty entries above it | yes (`WriteOp::AcceptorFloor`), at the floor point that `f + 1` learners reported |
| Checkpoint owner (`paros::client::checkpoint`) | the checkpoint it wrote, the position to truncate to | in the journal it checkpoints |

## 4. Normal flow

1. The writer (or a checkpoint owner, #230) sends `Truncate(leader_uuid, up_to_seq, seen)`,
   where `seen` is the `next_seq` of the latest view it saw.
2. The leader proposes it in a slot, like any command.
3. When the apply walk reaches that slot, the journal state machine judges it. It is
   accepted iff the uuid is the current leader; a stale or foreign caller is refused in place
   (`Outcome::TruncateRefused`). While the journal has no leader, the unset uuid is the current
   one, so anyone may send it. Accepted, `first_seq` rises to
   `up_to_seq`, clamped to `seen` and to `next_seq`, and never goes down (`Outcome::Trimmed`).
   The clamp to `seen` makes a copy of the call harmless: a handle that hears no answer sends
   it again, and a copy decided after more writes trims none of them (#1731 (repeated client call),
   decided by Pierre on 2026-12-12; [`docs/architecture/02-data-plane.md` at 7c5f3ab](https://github.com/PierreZ/paros/blob/7c5f3ab/docs/architecture/02-data-plane.md) §2.6).
4. After the walk, the node compacts: it drops every record up to the compaction target and
   emits `WriteOp::Truncate` with the sealed journal state, ordered after the walk's
   `SetChosenIndex` writes (`ColocatedNode::advance_chosen_index`).
5. Every node does steps 3 and 4 when its own walk reaches the slot, so every floor lands on the
   same decided point.

```mermaid
sequenceDiagram
    participant W as Writer
    participant L as Leader
    participant A as Acceptors
    participant N as Laggard
    W->>L: Truncate(uuid, up_to 500, seen 620)
    L->>A: Accept(b, 90, Truncate)
    A->>L: Accepted
    Note over L,A: slot 90 applied: first_seq = 500; each node compacts below it
    N->>A: CatchUpRequest(from slot 12)
    A->>N: TrimmedTo(point, journal state)
    Note over N: floor = point; promise unchanged
    N->>A: CatchUpRequest(from point)
```

### The window: old records are only on disk

A node keeps the learned records from its **window** up in memory. It raises the window when they
take more than `Limits::window_bytes` (no limit by default; `Command::footprint` counts the fixed
part of a record too). `floor <= window <= folded`, except after a
restart, while the fold is still below the window. A record below
the window is only in the durable learned log (#2208 (memory of a journal)). The window is no
floor: the node still holds the slot, serves it and folds it again. The core reads no disk, so a
step that needs an old record waits. The node names the slots (`ColocatedNode::recalls`), and the
driver steps the records in (`ColocatedNode::recalled`). It never names a slot whose record it knows
damaged, or one that it learned again and whose write is not durable yet. Three things can wait:

- the walk, at a retry of a write that it compares with the record at the same position, or, after
  a restart, at its own slots below the window;
- a truncation, because the client table at the new floor comes from the slots that it drops;
- a catch-up answer ([catch-up](catch-up.md) §5).

A wait changes when a verdict comes, never the verdict: it depends on the log alone. A record leaves
the memory only when it is folded, reported durable and, on an acceptor, below the acceptor floor.
So a Phase 1 or a repair finds each vote that it needs in memory. Until then a record stays, so the
memory can pass the limit.

A restart keeps the same window (`Storage::learned_window`). The load reads every learned record, a
part at a time, because it is the one place that finds a damaged one: it reports the slot
(`Storage::learned_faulty`), also below the window, and the node learns it again from a peer. That
record stays in memory until an fsync covers it. The fold starts from the sealed state at the floor, so
it asks for the old records like any other step.

## 5. Recovery flow

- **A laggard below a peer's floor.** The peer answers `TrimmedTo { point, state, start, next }`,
  the client table of `state` in pages (`Limits::table_page` rows each). The laggard
  drops what it holds below `point`, moves its chosen index to at least `point − 1`, raises its
  floor, takes the journal state, and catches up from there (`on_trimmed_to`). A point at or below
  its own floor teaches nothing.
- **A `Prepare` below the acceptor floor.** The acceptor refuses it with `PrepareOutcome::BelowFloor`,
  without moving its promise: those slots are chosen and gone, so no promise could report them.
- **A reboot.** The boot scan reads the floor and the sealed state; a truncated record is never
  recovered.
- **An interrupted checkpoint.** An owner that stops between its checkpoint and its truncate
  leaves the checkpoint mid-log and the floor where it was; a later owner's own run truncates
  (`"checkpoint: an owner stops between its checkpoint and its truncate"`,
  `workload/system.rs`). A superseded owner's truncate is refused by the fence.

## 6. Why it is safe

- **Only chosen slots go.** The floor moves only inside the chosen prefix ("a walk's compaction
  never outruns the chosen prefix"), and it drops learned records, never votes: a Phase 1 still finds
  the votes of a compacted slot. The votes go only below the floor point, where `f + 1` learners
  hold each slot. A candidate that asks below it either finds the votes, or meets a member that
  refuses its `Prepare`, which tells it that those slots are already chosen (the `node/gc.rs` module doc).
- **The jump moves no promise** (#180). A trim point says nothing about a ballot, so a node that
  jumps keeps every promise it made, and a candidate still collects promises by Phase 1. The jump
  only raises the floor and the chosen index, which is the same fact the peer already holds. A leader
  that jumps past its acceptor floor on a matchmaker deployment stops leading (`end_past_floor`),
  and a member campaigns again after two ticks with no leader.
- **One decision for every node.** Because truncation is a decided command judged at apply, every
  node computes the same `first_seq` at the same slot. The floor itself may lag per node; the
  journal's view does not.
- **The fence.** While a journal has a leader, a truncate under a superseded leader uuid is
  refused, so nobody who holds the tenant can truncate to a position that is not the current
  writer's checkpoint (#228). A journal with no leader has no fence: anyone
  may truncate it.

The compaction floor is per node and says "these slots are gone here"; the GC watermark is per
matchmaker and says "these configurations are gone". A compaction
does not move the acceptor floor: the votes stay until the floor point of `f + 1` learners passes
them. A GC request waits for a Phase-2 quorum of `C_b` whose acceptor floor is above its fence,
and for `f + 1` learners of `C_b` that hold the slots there
([configuration GC](configuration-gc.md)).

## 7. Liveness

- A truncation commits like a write: one slot, one Phase 2.
- Compaction is lazy, so it never blocks a walk; [Ceph §6] does the same, queuing the trim with
  the next transaction.
- A laggard heals in one round trip plus catch-up of the retained suffix.

## 8. Costs

- A `Truncate` consumes a slot and no position: positions stay dense (`journal/state.rs`).
- A trim-point jump costs one message and no bytes: the journal state is four scalars.
- The floor keeps every record a retained retry still reads, so it may sit below `first_seq`'s
  slot.

## 9. In paros

| What | Where |
|---|---|
| The judgment at apply | `paros-consensus/src/journal/state.rs`: `Control::Truncate`, `Outcome::Trimmed`, `Outcome::TruncateRefused` |
| The lazy compaction | `paros-consensus/src/node/learn.rs`: `advance_chosen_index`; `paros-consensus/src/replica.rs`: `compaction_target` |
| The floor ops | `paros-consensus/src/replica/learned.rs`: `LearnedLog::drop_below` (the replica's floor, `WriteOp::Truncate`, `WriteOp::TrimmedTo`); `paros-consensus/src/acceptor/retention.rs`: `Acceptor::raise_floor` (the acceptor's floor, `WriteOp::AcceptorFloor`) |
| The jump | `paros-consensus/src/node/catch_up.rs`: `serve_catchup`, `on_trimmed_to` |
| The window | `paros-consensus/src/replica/window.rs`: `Replica::window`; `Limits::window_bytes` |
| The client | `paros-client/src/lib.rs`: `truncate`; `paros-client/src/checkpoint.rs`: `Checkpointer`, `truncate_to` |
| The decision | [`docs/journal/02-data-plane.md` at 1c225fd](https://github.com/PierreZ/paros/blob/1c225fd1f3b5ac57846a92bba8f8a375225fb071/docs/journal/02-data-plane.md) §J2 |

**Judges today:**

- The models [`specs/tla/truncation/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/truncation/) and [`specs/tla/truncation-reconfig/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/truncation-reconfig/), and the trace spec [`specs/tla/node/TruncationTrace.tla` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/TruncationTrace.tla).
- [`specs/tla/replica-watermark/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/replica-watermark/), the acceptor floor on the watermark of `f + 1` learners when
  acceptors only vote (#1791): the acceptor floor is its own op, `WriteOp::AcceptorFloor`; it
  follows the floor point that a leader's beat carries, and the acceptor floor that a peer's
  `Nack` carries. [`specs/tla/node/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/) traces it
  (`RaiseFloor`, `TaughtFloor`, `Report`).
- `consensus-sim`'s flavors `Flavor::compaction` and `Flavor::compartments_compacting`, with the
  sites "cluster: a node's disk dropped a truncated prefix", "cluster: a node jumped to a trim
  point" and "cluster: a truncate raised first_seq".
- The oracle `FLOOR_HELD` of `consensus-sim`: `f + 1` learners that did not retire reported each
  acceptor floor.
- Every flavor walks again with no memory for old records (`Flavor::small_memory`), and the Quint
  model of the log takes those walks (`tests/models/cluster.rs`). A disk that answers late, in part
  or with damage serves the records, and "an old record is durable" judges each one below the window.
- Controls: `Mutant::CompactPastFold` (refused by the trace check), `Mutant::CorruptTrimJump`
  (caught by `JOURNAL_FOLD`) and `Mutant::FloorOnCompaction` (caught by `FLOOR_HELD`).

**Divergences from the sources:**

- [PML §5.5] lets each replica snapshot and truncate alone. paros truncates by a decided command,
  as [PAR §3.5.1]'s `gc` marker does, and keeps no snapshot.
- [PML §5.5] and [Ceph §6] heal a laggard with a snapshot or the missing values. paros sends a
  floor and four scalars, because the records below it are opaque and gone.
- [Ceph §6] trims a prefix and records the new floor, `first_committed`. paros trims only where a
  decided `Truncate` asked.

## 10. Pitfalls

- **A floor that drops a record a retry reads.** Dropping only up to the first retained record
  left a rebooted node nothing to compare a retained retry against: it folded `Refused` where
  every other node folded `Duplicate` ("every node judges a slot to the same outcome", witness
  9212868850674249062, #204; the `compaction_target` doc).
- **A jump that moves a promise.** A trim point is not a ballot. `TrimmedTo` carries none, so the
  jump can only move the floor and the chosen index, never the promise (#180's rule, pinned by the
  unit test `a_trim_point_jump_moves_the_prefix_and_never_the_promise`).
- **An unfenced truncate.** Before #228, anyone holding the tenant could truncate to a position
  that was not the leader's checkpoint.

## 11. Relatives

- [Catch-up](catch-up.md): the pull that meets a floor.
- [Corrupted storage recovery](corrupted-storage-recovery.md): nothing below the floor is faulty.
- [Boot safety](boot-safety.md): a wiped node is not a laggard.
- [Configuration GC and retirement](configuration-gc.md): the other floor.

## 12. Sources

- [PML] Chandra, Griesemer, Redstone, *Paxos Made Live*:
  `docs/references/papers/paxos-made-live/transcript.md` §5.5 (snapshots).
- [PAR] Alagappan et al., *Protocol-Aware Recovery for Consensus-Based Distributed Storage*:
  `docs/references/papers/protocol-aware-recovery/transcript.md` §3.5.1 (leader-initiated
  snapshots and the `gc` marker).
- [Ceph] `docs/references/ceph/mon-paxos-patterns.md` §6 (state sharing and trim).

[PML]: ../../references/papers/paxos-made-live/transcript.md
[PML §5.5]: ../../references/papers/paxos-made-live/transcript.md
[PAR]: ../../references/papers/protocol-aware-recovery/transcript.md
[PAR §3.5.1]: ../../references/papers/protocol-aware-recovery/transcript.md
[Ceph]: ../../references/ceph/mon-paxos-patterns.md
[Ceph §6]: ../../references/ceph/mon-paxos-patterns.md

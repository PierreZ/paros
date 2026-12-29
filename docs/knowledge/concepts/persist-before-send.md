# Persist before send

Group: Kernel. Status: verified 2026-10-31.

An acceptor's answer is a promise about its future: "I will refuse every ballot below `b`" or
"I accepted `v` at `b`". The promise holds across a crash only if the state behind it is on
stable storage **before** the answer leaves. paros makes this order structural: the core hands
the driver one batch, `Ready`, whose writes the driver persists before it sends the batch's
messages. A leader may safely make one exception: its own `Accept`s may leave before its
own vote is durable (#578 (leader sends Accept before its own fsync)). The driver of
`v0.2.0-alpha.1` did so; the node task of paros-journal persists first.

## 1. Problem

Paxos safety rests on two durable facts per acceptor ([PMS §2.2]: the promise and the
highest-ballot accepted proposal). [PMS §2.5] states the rule: an acceptor "records its
intended response **before sending it**" in stable storage. If a `Promise` or an
`Accepted` leaves first and the node crashes before the write lands, the node restarts without
the promise or the vote. It can then promise a lower ballot or accept a different value, and two
values can be chosen for one slot.

The rule is easy to state and easy to break in a driver: a message queue and a disk queue are
two queues, and nothing in a plain API orders them.

## 2. Model

- The single-decree model ([PMS §2.1]) with crash and restart.
- An fsync makes a write durable. A write that was not synced can be lost by a crash.
- paros adds storage faults beyond the papers: a failed writeback (fsyncgate, #720) and a full
  disk (#360). See [corrupted storage recovery](corrupted-storage-recovery.md).

## 3. Roles and state

| What | Durable? | Where |
|---|---|---|
| The promise (`HardState::max_promised_ballot`) | yes, fsync before any `Promise` | `contract/hard_state.rs` |
| An accepted record (`AcceptorWrite::AppendAccepted`) | yes, fsync before its `Accepted` | `contract/write.rs` |
| An acceptor floor (`WriteOp::AcceptorFloor`), a truncate, a trim-point jump | yes, fsync | `contract/write.rs` |
| A learner's watermark report (`WriteOp::Report`): it makes the learned records below it durable before the `ChosenWatermark` or `HeartbeatAck` that carries it leaves | yes, fsync | `contract/write.rs` |
| A learned record (`WriteOp::Learned`) and the chosen index (`WriteOp::SetChosenIndex`) | relaxed: no fsync needed | `contract/write.rs` |

A learned record and the chosen index can be relaxed because the chosen value is already durable
in the quorum of votes that chose it (the `MustSync` doc). A learned record comes before the chosen
index that covers it, and a store loses only a suffix of its relaxed writes, so a crash never leaves
a chosen index above a missing record. A crash that loses them lets the node learn those slots again
by catch-up.

## 4. Normal flow

The core never does I/O. Each step of the driver loop asks for one batch and processes its
buckets in a fixed order (the `Ready` doc, `paros-consensus/src/node/ready.rs`):

1. **Persist** `Ready::writes`, in order. Fsync the batch when `MustSync::for_batch` says
   `Sync`.
2. **Send** `Ready::messages`, only after step 1 is durable. Until the flush ends, the driver gives
   the node no other input: a second copy of a `Prepare` would get a `Promise` that needs no write
   of its own, and that answer would leave before the promise is durable. The same holds for a
   second copy of an `Accept`: the acceptor holds the vote, so it answers and writes nothing. A
   leader with proxy leaders gets one for each round, because it voted when it opened the round and
   its proxy leader then asks every acceptor.
3. **Learn** `Ready::committed`: ack the clients waiting on those slots.
4. **Answer** `Ready::read_states`, after step 3.
5. Call `Ready::advance`.

`Ready` holds the unique mutable borrow of the node, so a second `ready()` before `advance()`
is a **compile error**. etcd-raft only panics at run time (the `Ready` doc;
`docs/analysis/go-raft/etcd-raft-sans-io-patterns.md` §2).

```mermaid
sequenceDiagram
    participant L as Leader
    participant A as Acceptor (core)
    participant D as Acceptor (driver)
    participant S as Disk
    L->>A: Accept(b, 7, w)
    Note over A: admit: b >= promise; record in memory
    A->>D: Ready { writes: [AppendAccepted], messages: [Accepted] }
    D->>S: write + fsync
    S-->>D: durable
    D->>L: Accepted(b, 7)
    D->>A: advance()
```

**The leader exception** (#578, commit `25d00a7`). A leader's `Accept` promises nothing about
the leader's own state: it asks the others to vote. So the driver of `v0.2.0-alpha.1` sent a batch's
`Accept`s **before** its flush, and the rest of the batch after it (`split_early` and `send_early` in
`paros-roles/src/node/ready.rs`, at the tag `v0.2.0-alpha.1`). The leader's own vote counts only once it is durable: the
loop steps nothing of the journal until the flush returns. [PML §4.2] describes the same
optimization: the master "writes after sending accept; others write before sending ack". etcd-raft
documents it too, after Raft thesis §10.2.1 ([etcd-raft replication §1]).

`split_early` sends nothing early when the batch raises the promise (`SetPromise`): every
message of such a batch waits for the flush ("only from a batch that does not raise the
promise", the `split_early` doc).

**The journal's flight rule** (#1255 (journal sans-IO contract),
[`docs/journal/04-roles.md` at 1c225fd](https://github.com/PierreZ/paros/blob/1c225fd1f3b5ac57846a92bba8f8a375225fb071/docs/journal/04-roles.md) §J4.2). The journal's roles replace the one batch in flight
with ids: each persist batch has an id, each send names the persist id it waits on, and the
driver transmits a send only once that batch is durable. The driver may then pipeline and group
commit. A reply that writes nothing (a second copy of a `Prepare` at the promised ballot) waits
on the **last** batch the role emitted, not on a batch of its own step. etcd-raft states the same
rule: no message is sent until "all Entries written by any previous Ready batch" are persisted
([etcd-raft replication §1], `doc.go:79`).

## 5. Recovery flow

- **A crash before the fsync.** No answer left, so no peer counts the lost state. The node
  restarts with its older promise and records. This is safe: an un-sent promise binds nothing.
- **A crash inside the write of a batch.** The disk holds the whole batch, nothing of it, or its
  records (votes, learned records, sealed state) with the scalars of the batch before (the
  `WriteOp` doc). No answer left, so the node may forget those scalars, except what a record
  proves: a vote is a promise of its ballot, and a vote at a ballot of the node's own says that it
  won that ballot. The store raises both at the boot, and the core refuses to boot without them.
- **A crash after an early `Accept`, before the leader's own fsync** (the driver of
  `v0.2.0-alpha.1`; the node task of paros-journal sends nothing before its persist). That driver
  names this moment with `hint!("accepts sent, own vote not durable")`. The leader's copy is lost, never a
  decision: a slot is chosen only by a quorum of durable votes, and the restarted node
  campaigns under a fresh ballot (the `send_early` comment).
- **A relaxed chosen index lost.** The node boots with a lower chosen index. A follower pulls
  the prefix again on the leader's next beat. A leader advertises the lower value in its beat,
  and a follower that is ahead pushes the prefix back (catch-up card).
- **The boot scan re-asserts the pairs.** What a batch wrote is read back at boot and checked
  against the same rules (`assert_invariants` at boot; the paired assert on `Ready::writes`).

## 6. Why it is safe

The single-decree proof (single-decree card, §6) treats a promise and a vote as facts that stay
true. Persist before send makes that hold across crashes: every answer a peer counts is backed by
a durable write on its sender. A crash can only lose state that no peer counted.

The leader exception does not weaken this. A leader's `Accept` is a request, not a vote. The
leader's own vote is counted in its own tally only after the flush, so a quorum is still a
quorum of durable votes.

## 7. Liveness

The rule costs latency, not liveness. A disk that never syncs blocks the node, the same as a
crash. A batch that fails stops the task, and its process starts again from what the disk holds.

A disk is full for a node when a vote does not fit in the space that its files already hold.
The node then stops at each vote and starts again. A promise still fits, because it writes over
the metainfo. One full disk costs one copy, and the journal goes on. When fewer nodes than a
Phase-2 quorum have room, the journal stops: a truncate is a chosen command, so it needs votes
too, and each new leader first proposes again the writes that were in flight. Only room that
comes from outside the journal ends that state today
([#2292 (full disks and the truncate)](https://github.com/PierreZ/paros/issues/2292)). No record
is lost.

A slow disk should not cost the leadership. A node of paros-journal is one task: it waits for its
disk before it sends, so one call that outlasts the election timeout would depose a leader that
works. The leader repeats the last beat that it sent while it waits, for as long as its disk moves data
(D22 of [`paper-departures.md`](../../design/paper-departures.md)). It stops 3 s after the last piece
(`Tunables::repeated_beats`), so a leader whose disk hangs still falls. This breaks no rule of this card: the beat
left before, after the flush of its own batch, and a copy says nothing about the batch that is in
flight.

## 8. Costs

- One fsync per acceptor per batch on the write path, one per promise on Phase 1.
- Batching amortizes the fsync: one `Ready` can carry many records.
- Before #578, a write paid two flushes in series: the leader's, then the followers'. After it,
  the two run in parallel. On `parosctl bench --local 3` (at the tag `v0.2.0-alpha.1`) with 5 ms per flush, throughput went
  from 41.5 to 74.8 writes/s and p50 from 23.3 to 11.9 ms (commit `25d00a7`).
- A batch that only learns slots and moves the chosen index pays no fsync (`MustSync::Relaxed`).
  In paros-journal, where each write to the store is synced, a node and a replica keep such a batch
  in memory and write it in front of the next batch that needs a sync (except the batch of a win, `WriteOp::is_win`: the
  followers must hear their leader before a slow disk wrote large records), once 1,024 writes wait, or at
  the first beat after `Tunables::learned_wait` (`paros-journal/src/task/relaxed.rs`). A watermark report is a sync, so the
  learned records that it names are on disk before it leaves. A learner reports about once in five
  seconds (`Limits::report_beats`), not on each beat: on a disk of 100 calls a second, a report and a new
  acceptor floor for each write took more of the disk than the votes.

## 9. In paros

| What | Where |
|---|---|
| The batch and its order | `paros-consensus/src/node/ready.rs`: `Ready`, `writes`, `messages`, `committed`, `read_states`, `advance` |
| The durable scalars and their contract | `paros-consensus/src/contract/hard_state.rs`: `HardState` |
| The write ops and the fsync rule | `paros-consensus/src/contract/write.rs`: `WriteOp`, `AcceptorWrite`, `MustSync::for_batch`, `WriteOp::needs_sync` |

The rule is stated in the `Ready` doc (the five steps) and the `HardState` doc (the durability
contract). `docs/analysis/go-raft/etcd-raft-sans-io-patterns.md` §2 compares the shape with
etcd-raft's.

**Asserts in the code:**

- `"a batch persists no promise or record above the promise in memory"` (`Ready::writes`).
- `"a promise or a vote is always fsync'd"` (`MustSync::for_batch`).
- `"no Accept waits behind a flush that keeps the promise"` and `"every Accept of the batch left
  before its flush"` (`paros-roles/src/node/ready.rs`, at the tag `v0.2.0-alpha.1`).

**Judges today:**

- `PERSIST_BEFORE_SEND`, "a vote leaves a node only once its disk holds it"
  (`consensus-sim/src/oracle/ledger.rs`); its control is `Mutant::SkipPersist`. The walk crashes a
  node before its batch is durable and between persist and send ("cluster: a node crashed before
  its batch was durable", "cluster: a node crashed between persist and send"), and inside the
  write, where the disk keeps the records alone ("cluster: a crash kept a vote, not
  the scalars beside it" and its siblings). The controls of that image are `Mutant::BareVote` (a vote proves no
  promise) and `Mutant::BareWin` (a vote proves no win): the boot of the core refuses both. A crash may
  lose a write that no fsync covered ("cluster: a crash lost a write no fsync covered"), with
  `PREFIX_SHRINKS` as the oracle and `Mutant::LoseChosenIndex` as its control.
- journal-sim's judge "held" (`journal-sim/src/under_test/held.rs`): a watermark that leaves a node
  or a replica names only slots that its disk holds. Its controls are
  `a_store_that_holds_a_report_before_its_slots_turns_red` and
  `a_report_that_leaves_before_its_slots_are_durable_turns_red`.
- The journal state
  model treats the acceptor's state as memory, a queue of writes and a disk
  ([`specs/tla/journal-state/` at 1c225fd](https://github.com/PierreZ/paros/tree/1c225fd1f3b5ac57846a92bba8f8a375225fb071/specs/tla/journal-state), #1309 (the state is the disk)).

**Divergences from the sources:**

- [PMS §2.5] says nothing about the leader's own vote. paros follows [PML §4.2]: the leader's
  `Accept`s leave first.
- [PML §4.2] counts five naive disk writes per instance. paros writes the proposer's state not
  at all: the proposer is volatile, and its allocator frontier is the acceptor's own log
  (`record_own_round`).
- paros relaxes the chosen index. The papers do not separate the commit index from the votes.

## 10. Pitfalls

- **A storage fault that lies.** A failed writeback can leave the kernel's page clean with the
  bytes not on disk, so a retried fsync "succeeds" (fsyncgate). paros drops the cached pages of a
  store's files at every open, so the open reads what the device holds (#720, commit `f21c0a7`,
  [`docs/architecture/05-failure-model-and-zones.md` at 7c5f3ab](https://github.com/PierreZ/paros/blob/7c5f3ab/docs/architecture/05-failure-model-and-zones.md)). Persist before send is only as strong as
  the fsync.
- **Async drivers.** The `Ready` accessors borrow node buffers, so a guard must not be held
  across an `.await`. The driver copies the buckets, calls `advance()`, awaits its I/O, then
  calls `advance_recovery` (the `Ready` doc).
- **An early message that promises.** Only `Accept` may leave early. A `Promise` or an
  `Accepted` in the early half would be a safety bug. `split_early` keeps them late by
  construction: only `Message::Accept` goes into the early half.

## 11. Relatives

- [Single-decree Paxos](single-decree-paxos.md): the two durable facts.
- [Multi-Paxos log](multi-paxos-log.md): one durable write per acceptor per command.
- [Catch-up](catch-up.md): how a lost relaxed chosen index heals.
- [Corrupted storage recovery](corrupted-storage-recovery.md): torn tails, faulty records and
  failed writes.
- [Boot safety](boot-safety.md): the format marker lands before the first promise.

## 12. Sources

- [PMS] *Paxos Made Simple*: `docs/references/papers/paxos-made-simple/transcript.md` §2.2 (the
  two facts), §2.5 (stable storage before the response).
- [PML] *Paxos Made Live*: `docs/references/papers/paxos-made-live/transcript.md` §4.2 (five naive
  writes; the master writes after it sends `accept`).
- [etcd-raft replication §1]: `docs/references/etcd-raft/replication.md` §1 (`msgsAfterAppend`,
  `raft.go:546`; `doc.go:79`).
- `docs/analysis/go-raft/etcd-raft-sans-io-patterns.md` §2 (the `Ready`/`Advance` handshake).

[PMS §2.1]: ../../references/papers/paxos-made-simple/transcript.md
[PMS §2.2]: ../../references/papers/paxos-made-simple/transcript.md
[PMS §2.5]: ../../references/papers/paxos-made-simple/transcript.md
[PML §4.2]: ../../references/papers/paxos-made-live/transcript.md
[etcd-raft replication §1]: ../../references/etcd-raft/replication.md

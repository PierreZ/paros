# Corrupted storage recovery

Group: Storage. Status: verified 2026-11-11.

Paxos assumes stable storage. A real disk breaks that: a block returns an error, or silently
returns other bytes ([PAR §2.1]). **Protocol-aware recovery** (CTRL) uses the copies other nodes
hold. The store detects a damaged record and reports its identity; the protocol then decides,
per slot, whether the value may have been chosen. In paros a damaged accepted record is
**faulty**: its slot and ballot are known, its value is lost. A `Promise` reports it as a third
answer beside `have` and `none`, and **faulty is silence, never denial**: it never counts as
"nothing accepted here".

## 1. Problem

[PAR §2.3] shows that every common reaction is unsafe or unavailable. To crash on a fault is safe,
but one persistent fault keeps the node down. To truncate the log at the fault, or to delete and
rebuild, loses committed data: the faulty node and lagging nodes form a majority and choose new
values over the lost ones (Fig. 2). [PML §5.1]'s non-voting rebuild can still let an old leader
overwrite a committed entry. CTRL is "safe + highly available in all cases".

## 2. Model

- Crashes and network faults, plus **persistent** data that is corrupted or cannot be read
  ([PAR §3.1]).
- The guarantee ([PAR §3.2]): if one correct copy of a committed item exists, it is recovered, or
  the system waits for it. If every copy is faulty, the system correctly stays unavailable.
- Paxos is not Raft: a leader holds every possibly-chosen value only **after** Phase 1, and slots
  are chosen out of order (`docs/analysis/storage/ctrl-multipaxos-restatement.md`, R1 and R3).

## 3. Roles and state

| Role | State | Durable? |
|---|---|---|
| Store (`paros-storage` on `moonpool-journal`, at the tag `v0.2.0-alpha.1`) | each entry's identity apart from its value; two checksummed copies of the metainfo | yes |
| Acceptor | its readable records, and the `faulty` set: slot → ballot of a record it can no longer read | the records yes; the faulty set is rebuilt by the boot scan |
| Replica half of a node (`replica/learned.rs`) | its learned records, and the `faulty` set of learned records it can no longer read | the records yes (relaxed writes); the faulty set is rebuilt by the boot scan |
| Leader (`Election`, then `RepairProbe`) | per faulty slot: the `have` reports, the qualifying answers, the blocked slots | no |

The store follows [PAR §3.3] (CLSTORE). It tells a torn write (never acknowledged: discarded) from
a damaged entry whose persist record survived. A damage in the last batch of a one-sync commit is
**ambiguous**, because a crash and rot look alike there (CTRL Theorem A.1). Both damaged and
ambiguous accepted entries are reported faulty, with their identity (the `journal.rs` module doc).

The torn-write rule holds only for a batch that was never acknowledged. A commit's metainfo names
its own batch as the **high-water mark** (moonpool #411 (void only above the high-water mark)).
At or below the mark, a slot whose record and entry are both damaged is a double fault, and the
journal refuses to open; it is never discarded as a torn tail. An idle journal's last batch would
stay above the mark for a long time, so the store writes its metainfo once after
`idle_witness_ticks` quiet beats (#991 (metainfo write on idle), `LogStorage::idle_beat`).

## 4. Normal flow

At an election, each acceptor answers every slot of the suffix with one of three states (R2):
`have(ballot, value)`, `none`, or `faulty(ballot)`. For a slot some member reports faulty, the
leader decides ([PAR §3.4.3], restated in R3):

- **Case 1, a `have`.** Re-propose the value at the new ballot through the normal P2c path. The
  `Accept` overwrites the faulty record on every holder.
- **Case 2, a full Phase-1 quorum of qualifying answers with no `have`.** No value can be chosen
  there below the ballot: decide `Noop` at **that slot only**.
- **Case 3, neither.** Wait. The slot stays blocked, and the **repair probe** keeps asking the
  members that did not answer, at the leader's ballot. A learn of the slot does not free it: the
  leader role reads no replica. A floor point (or a trim-point jump) above the slot frees it,
  because `f + 1` replicas then hold the slot.

```mermaid
sequenceDiagram
    participant L as New leader (ballot b)
    participant A1 as Acceptor 1 (rotted copy)
    participant A2 as Acceptor 2
    participant A3 as Acceptor 3 (slow)
    L->>A1: Prepare(b)
    L->>A2: Prepare(b)
    L->>A3: Prepare(b)
    A1->>L: Promise: slot 7 faulty(b1)
    A2->>L: Promise: slot 7 none
    Note over L: Case 3: slot 7 blocked, repair probe open
    L->>A3: Prepare(b) again (straggler)
    A3->>L: Promise: slot 7 have(b1, v)
    Note over L: Case 1: re-propose v at b
    L->>A1: Accept(b, 7, v), overwrites the faulty record
```

A blocked slot also holds the apply walk, exactly like an unchosen gap: nothing applies out of
order.

## 5. Recovery flow

- **A chosen slot lost locally.** A faulty learned record is a hole of the chosen log. Catch-up
  heals it: the node pulls from its first unhealed slot, and a peer never serves past its own
  faulty slot ([catch-up](catch-up.md)). A `Commit` of the slot or a Phase 1 heal of a new leader
  heals it too.
- **A faulty vote inside the learned prefix.** The replica reads the slot from its learned
  record, so nothing waits on the vote. The vote stays faulty: a learn writes no vote
  (Compartmentalized Paxos §3.3). A Phase 2 at the slot writes it again, and a raise of the
  acceptor floor past the slot drops it.
- **A damaged sealed state.** What the slots below the replica's floor folded to, with the client
  table, is one entry of the store of a node (paros-journal-moonpool), and it has no local twin.
  The node boots with no replica floor and no chosen index, and keeps its promise and its votes.
  It folds the learned records that it still holds from slot zero, or a peer whose floor is
  higher answers its catch-up with a `TrimmedTo` that carries the state
  ([catch-up](catch-up.md)). That peer can lag, and its state can be below the floor that the
  node lost. The node runs from such a state, but the slots between the two floors still have one
  copy less. So the store keeps the damaged entry and writes the older state beside it. It is whole
  again when it writes a state at or above the lost floor, or when it holds each slot from the
  older state up to the lost floor as a learned record.
- **A leader that cannot finish.** A repair probe that stays blocked for
  `REPAIR_TIMEOUT_ELECTIONS` election timeouts makes the leader resign, so another node, perhaps
  the holder of the missing copy, can try ([PAR §4], LogCabin's recovery timeout).
- **Metainfo damage.** The promise is a statement about the node's own future, which no quorum
  knows, so the metainfo is repaired only from its local twin. Both copies lost is a crash
  ([PAR §3.3]: "Metainfo cannot be recovered from other nodes").
- **A metainfo rolled back.** Two lost writes of one update put the older metainfo back, and the
  promise with it. The log proves it in two ways. A batch of a later open than the metainfo makes
  the journal refuse to open (moonpool #412). A held ballot, accepted or faulty, above the promise
  makes the acceptor's boot refuse the journal (#992 (rolled-back promise),
  `paros::storage::boot::check_promise`): a corruption verdict for that journal, not an assert
  that stops the process.
- **A rotted persist record.** The scrub reads the persist records of its page again
  (moonpool-journal's `verify_records`). A damaged one is found while its entry stands, and the
  next append of the slot writes both again (#992 (scrub of records)). Without it, a second fault
  on the entry before the next open would be a double fault.
- **A rotted spare.** Rot can strike a node while it is out of every configuration, and nothing
  reads its store then. A node is a spare only once a scrub read its whole store and each entry
  that the store knows to be damaged is written again (departure M12 in
  `docs/design/paper-departures.md`; `Feedback::Node::whole` in `paros-journal`).
- **A double fault, a lost batch, a damaged file.** The journal refuses to open: a crash verdict.
- **A storage error at run time.** The task stops at its first batch that fails, and its process
  starts again and reads only what the disk holds. A full disk is such an error at each vote that
  does not fit; a merge or a scrub that finds no room stops no task. What a full disk costs is in
  [persist before send](persist-before-send.md), section 7.

## 6. Why it is safe

**Faulty is silence.** A faulty report never counts toward `none`. An acceptor that misreports a
rotted copy as `none` lets a unanimous-looking quorum fill a chosen slot with `Noop`: two values
for one slot (R2, and a red demo the restatement records).

**The qualifying rule** (R2/R3, `proposer.rs`). Let `threshold` be the highest `have` ballot at
the slot. A value chosen at or below it equals the best `have` (the P2c chain). A value chosen
above it would leave a record above `threshold` on a member of every Phase-2 quorum. So an answer
qualifies when it reported `none`, or a record at a ballot `<= threshold`. A slot is decidable
once the qualifying answers hold a Phase-1 quorum of **every** prior configuration.

**Repair never deletes promised or accepted state.** A faulty record is overwritten only by an
`Accept` at a ballot at or above the node's promise, or by a chosen value. Nothing on the recovery
path lowers the promise, un-accepts a slot or rewinds the chosen index (R4 and "the single most
important rule").

Fault attribution is **per slot, never per node**: a faulty acceptor stays a full voting member
for every other slot.

## 7. Liveness

- With one clean copy reachable, the cell converges ([PAR §3.2]).
- With no clean copy of a chosen slot, the cell stays unavailable for that slot, by design. That
  is a fault beyond the promise of the set, so the simulator refuses it first (decision 16, step
  1.9 of the rework, decided on 2026-11-17): an outage's planned loss keeps a quorum of clean
  copies, and the safety oracle `"storage: an unrecoverable slot is never accepted again"` still
  judges every planned loss.

## 8. Costs

- A repair moves one entry, not the log. [PAR §5.2]: with the first of 30,000 entries corrupted,
  LogCabin's truncate re-transferred everything (1.24 s, 32 MB); CTRL fixed the one entry (1.2 ms,
  7 KB).
- [PAR §5.2]: identifier writes cost 8–10% of write throughput on HDD and at most 4% on SSD.
- An identity stored apart from each value, and two copies of the metainfo ([PAR §3.3]).
- A blocked slot costs availability at that slot until a straggler answers.

## 9. In paros

| What | Where |
|---|---|
| The faulty set and the tri-state page | `paros-consensus/src/acceptor.rs`: `Acceptor::faulty()`, `PromisePage` |
| The decision rule | `paros-consensus/src/proposer.rs`: `qualifying_answers`, `slot_decidable`; `proposer/election.rs` (the faulty-slot tally) |
| The repair probe | `paros-consensus/src/proposer/probe.rs`: `RepairProbe`; `paros-consensus/src/node.rs`: `REPAIR_TIMEOUT_ELECTIONS` |
| Detection | `paros-storage/src/journal.rs` (the module doc's *Corruption* section) |
| The tail witness | `paros-storage/src/journal/node.rs`: `JournalStorage::idle_beat`; `paros-roles/src/node/shared.rs`: `Shared::idle_beat` |
| The promise check | `paros-storage/src/boot.rs`: `check_promise`; `paros-roles/src/node/journals.rs`: `boot_journal` |
| The record scrub | `paros-storage/src/journal/node.rs`: `JournalStorage::scrub`, `judge` |
| The design | `docs/analysis/storage/ctrl-multipaxos-restatement.md`, `docs/analysis/storage/clstore-record-contract.md` |

**Judges today:**

- `consensus-sim`'s `Action::Rot` (`cluster/faults.rs`): a disk loses the value of one record and
  keeps its identity; the split floor makes half the rots strike where a trim point must resolve
  them. Each rot also rots one learned record. Flavors `Flavor::disk_faults` and
  `Flavor::disk_faults_three`; sites "cluster: a disk rotted a chosen record", "cluster: a disk
  rotted a learned record", "cluster: a disk rotted a record below a peer's floor" and "cluster: a
  scrub wrote a rotted record again".
- `ONE_VALUE` judges each step; `Mutant::HideFaulty` (a `Promise` that drops its faulty records)
  is refused by the trace check ([`specs/tla/node/FaultsTrace.tla` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/FaultsTrace.tla)).
- The models: the faulty entries of CTRL and the repair probe in [`specs/tla/truncation/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/truncation/), CTRL on
  a grid in [`specs/tla/ctrl-grid/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/ctrl-grid/). Journal segments left `paros-consensus`; their copies were
  checked in [`specs/tla/ctrl-segments/` at 1c225fd](https://github.com/PierreZ/paros/tree/1c225fd1f3b5ac57846a92bba8f8a375225fb071/specs/tla/ctrl-segments).

**Divergences from the sources:**

- [PAR §3.4.2] discards a `dontHave` entry **and every entry after it**. Multi-Paxos chooses slots
  out of order, so paros fills `Noop` at that slot only, and nothing is discarded (R3).
- [PAR §4]'s LogCabin adds a recovery RPC (ZooKeeper modifies Phase 1). In paros the `Promise` is the recovery query, and
  the repair rides the existing `Accept`, `Commit` and catch-up paths.
- A slot is decided over **every** prior configuration of a matchmaker deployment, not one
  majority: entry D13 of [`paper-departures.md`](../../design/paper-departures.md).
- Snapshot recovery ([PAR §3.5]) does not apply: paros runs no application and takes no snapshot
  (#186).

## 10. Pitfalls

- **Faulty counted as none.** Two values for one slot (R2, and a red demo the restatement records).
- **Faulty counted as none in the seal end.** A seal end from readable votes only lands at or
  below a chosen slot whose top copy rotted; the new grid then writes a second value above the
  end, and the retire stops the acceptors that hold the chosen copy ([`specs/tla/seal-ctrl/` at 1c225fd](https://github.com/PierreZ/paros/tree/1c225fd1f3b5ac57846a92bba8f8a375225fb071/specs/tla/seal-ctrl),
  control `end_readable` (at commit `1c225fd`)).
- **Asking only the newest configuration.** A successor whose members never held the slot filled
  it with `Noop` while the departed member that held its only clean copy was down. The sweep went
  red on two values for one slot (#267, witness 9147512841470386050; the `slot_decidable` doc).
- **A torn tail that was acknowledged.** Two faults on a last batch that a client already saw
  durable read like a crash in the middle of its commit. The acceptor then answers "nothing
  accepted here" for a slot it voted on. Only a witness (the metainfo's high-water mark) tells
  the two apart (#991, moonpool #411).
- **Truncate on fault.** The whole class of [PAR §2.3]'s silent data loss: a local "discard" must
  only ever be a decided `Noop` that replicates through consensus.

## 11. Relatives

- [Election, P2c merge and gap fill](election.md): the Phase 1 that carries the tri-state.
- [Catch-up](catch-up.md): how a chosen slot lost locally heals.
- [Persist before send](persist-before-send.md): the ordering the store keeps.
- [Boot safety](boot-safety.md): a lost disk is not a corrupted record.
- [Truncation and the trim-point jump](truncation.md): the floor below which nothing is faulty.

## 12. Sources

- [PAR] Alagappan et al., *Protocol-Aware Recovery for Consensus-Based Distributed Storage*:
  `docs/references/papers/protocol-aware-recovery/transcript.md` §2.1, §2.3, §3.1–§3.5, §4,
  §5.2, Appendix A.
- [PML] Chandra, Griesemer, Redstone, *Paxos Made Live*:
  `docs/references/papers/paxos-made-live/transcript.md` §5.1.
- paros's restatement: `docs/analysis/storage/ctrl-multipaxos-restatement.md` (R1–R4).

[PAR]: ../../references/papers/protocol-aware-recovery/transcript.md
[PAR §2.1]: ../../references/papers/protocol-aware-recovery/transcript.md
[PAR §2.3]: ../../references/papers/protocol-aware-recovery/transcript.md
[PAR §3.1]: ../../references/papers/protocol-aware-recovery/transcript.md
[PAR §3.2]: ../../references/papers/protocol-aware-recovery/transcript.md
[PAR §3.3]: ../../references/papers/protocol-aware-recovery/transcript.md
[PAR §3.4.2]: ../../references/papers/protocol-aware-recovery/transcript.md
[PAR §3.4.3]: ../../references/papers/protocol-aware-recovery/transcript.md
[PAR §3.5]: ../../references/papers/protocol-aware-recovery/transcript.md
[PAR §4]: ../../references/papers/protocol-aware-recovery/transcript.md
[PAR §5.2]: ../../references/papers/protocol-aware-recovery/transcript.md
[PML]: ../../references/papers/paxos-made-live/transcript.md
[PML §5.1]: ../../references/papers/paxos-made-live/transcript.md

# Boot safety: the format marker, and a wiped node never rejoins

Group: Storage. Status: verified 2026-10-31.

An acceptor's promise is a statement about its own future that no other node holds. A node that
lost its disk and boots empty would answer a Phase 1 with "nothing accepted" for slots it once
voted on: it **reneges** on its promises ([PML §5.1]). An empty disk looks exactly like a first
boot, so paros does not guess. The store carries a durable **identity mark**, and a node whose store holds no mark
does not run (`TaskError::Blank` of `paros-journal`). A wiped node
**never rejoins**: the acceptor set heals around it by reconfiguration, and a wiped matchmaker is
replaced by a handover.

## 1. Problem

- [PML §5.1]: an inaccessible file is indistinguishable from a fresh empty disk. Chubby leaves a
  marker in GFS at first start-up; an empty disk with an existing marker means corruption.
- [PML §5.1] then rebuilds the replica as a **non-voting** member until it sees one full Paxos
  instance start. [PAR §2.3] shows that this "MarkNonVoting" can still violate safety: lost
  promises let an old leader overwrite a committed entry.
- A node that restarts under an edited configuration (another membership, another quorum
  system) would count quorums its peers do not.

## 2. Model

- A crash keeps the disk; a **wipe** loses it whole. A wipe is not a corrupted record: CTRL
  needs the record's identity, and a wiped disk has none ([corrupted storage
  recovery](corrupted-storage-recovery.md)).
- A refusal is a result, never a panic: a wiped disk is a fault that a correct cell meets.

## 3. Roles and state

| Role | State | Durable? |
|---|---|---|
| Node store (`paros-journal`) | the identity mark: the `Config` of the node, with its id and its journal | yes, written when the program creates the node, before the first promise |
| Matchmaker store (`paros-consensus`) | the format marker `MatchmakerHardState::formatted` of a bootstrap member | yes, written by the init of the deployment |
| Machine (`parosd`) | its manifest: a random machine id, its plan and its formatted stores | yes, whole or lost, never older |

## 4. Normal flow

1. **First start.** The program formats the store of a node once, when it creates the node: the
   store then holds the identity mark. The mark lands before the node makes its first promise.
2. **A restart.** The node loads its store: the mark names the same node and journal, and the
   core rebuilds from the store.
3. **The checks** (`paros-journal/src/task/node.rs`):

| Store | Result |
|---|---|
| the mark of this node | boot |
| no mark (wiped, or never formatted) | `TaskError::Blank` |
| the mark of another node or journal | `TaskError::NotItsStorage` |

A refused node writes nothing and sends nothing.

## 5. Recovery flow

- **A wiped node.** It never runs under its id again. The program runs `run_lost` under the old
  id, so that the journal controller learns at once that the node is lost and replaces it first.
  A spare under a new id heals by catch-up and `TrimmedTo` ([reconfiguration](reconfiguration.md)).
  A trim-point jump restores the floor, never the promise ([truncation](truncation.md)).
- **A wiped matchmaker.** A bootstrap member whose store has no format marker boots inactive: it
  serves nothing until a bootstrap of a later generation reaches it. It is replaced through a
  matchmaker-set handover, never rejoined ([matchmaker generations](matchmaker-generations.md)).
- **A wiped `parosd`.** A machine that loses its manifest is a new machine: it deletes every store
  and draws a new id (`crates/bin/parosd/src/disk.rs`). It then says that the nodes of its old id
  are lost, and the journals replace them ([the cell](../../design/cell.md)). A disk that fails
  to answer is no loss: the machine stops and reads the manifest again.

## 6. Why it is safe

- **The promise survives or the node stays out.** A booted acceptor either holds every promise it
  ever made (its store carries the mark, and the mark landed before the first promise), or it
  does not run. A wiped node never answers a Phase 1, so it can never renege.
- **Rejoining as non-voting is not enough.** [PAR §2.3] shows MarkNonVoting violating safety.
  paros does not try to make a wiped identity safe again; it retires the identity. The core never
  books a removed id again, so a new id is the only way back.
- **The mark names its node and its journal.** A program that gives a node the store of another
  gets `NotItsStorage`, so a node never counts the votes of another as its own.

## 7. Liveness

- A wiped acceptor costs one member until the reconfiguration lands; a configuration that keeps a
  Phase-1 quorum stays live meanwhile.
- The journal simulation wipes disks near the limit of what a journal heals, and after the faults
  stop every journal serves again.

## 8. Costs

- One durable write and one sync when a node is created.
- A wiped node is a full replacement: a new identity and a reconfiguration, not a local repair.

## 9. In paros

| What | Where |
|---|---|
| The identity mark and the refusals | `paros-journal/src/task/node.rs`: `TaskError::Blank`, `TaskError::NotItsStorage` |
| A lost node | `paros-journal/src/task.rs`: `run_lost` |
| The matchmaker marker | `paros-consensus/src/matchmaker/state.rs`: `MatchmakerHardState::formatted`, `resolved_phase` |
| The machine identity | `crates/bin/parosd/src/disk.rs`: the manifest |

**Judges today:**

- The core boots from its `Storage` (`paros-consensus/src/node/boot.rs`, probe "boot: the fold
  stops at a hole under the chosen prefix"), and a retired node that boots again keeps its
  checked `RetireMark` and never rejoins. The walks restart nodes from their disks ("cluster: a
  node restarted from a disk with a promise").
- A bootstrap member whose store has no marker boots `Inactive` (probe "matchmaker: a bootstrap
  member whose store lost its contents boots inactive"). The handover flavor of the walks wipes
  one bootstrap matchmaker's disk ("cluster: a wiped bootstrap matchmaker booted inactive"), and
  [`specs/tla/handover/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover/) checks the rule (control `wipe_active`).
- journal-sim must reach "paros-journal: a node refuses a blank storage" and "a wiped node never
  runs under its id".

**Divergences from the sources:**

- [PML §5.1] rebuilds a corrupted replica as non-voting. paros never rejoins a wiped identity.
- [PML §5.1] keeps the marker in GFS, outside the node. paros keeps it on the node's own store,
  and a `parosd` machine keeps its id in its own manifest.

## 10. Pitfalls

- **An empty store taken as a first boot.** `ColocatedNode::new` cannot tell an empty-but-openable
  store from a first boot, so the refusal happens in the driver, on the identity mark (the
  `node/boot.rs` doc).
- **A manifest older than the stores.** A machine that boots from an old manifest would run a
  store under a task that it no longer holds. The manifest is whole or lost, never older, and a
  machine that lost it deletes every store first.

## 11. Relatives

- [Corrupted storage recovery](corrupted-storage-recovery.md): a damaged record, not a lost disk.
- [Truncation and the trim-point jump](truncation.md): the jump that restores a floor, never a
  promise.
- [Reconfiguration as a round change](reconfiguration.md): how the acceptor set heals around a
  wiped node.
- [Persist before send](persist-before-send.md): the marker lands before the first promise or
  registration.

## 12. Sources

- [PML] Chandra, Griesemer, Redstone, *Paxos Made Live*:
  `docs/references/papers/paxos-made-live/transcript.md` §5.1 (disk corruption, the GFS marker).
- [PAR] Alagappan et al., *Protocol-Aware Recovery for Consensus-Based Distributed Storage*:
  `docs/references/papers/protocol-aware-recovery/transcript.md` §2.3 (MarkNonVoting).

[PML]: ../../references/papers/paxos-made-live/transcript.md
[PML §5.1]: ../../references/papers/paxos-made-live/transcript.md
[PAR]: ../../references/papers/protocol-aware-recovery/transcript.md
[PAR §2.3]: ../../references/papers/protocol-aware-recovery/transcript.md

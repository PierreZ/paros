# Pipelining and recovery by a new round

Group: Kernel. Status: written 2026-12-15.

A stable leader does not wait for slot `i` to be chosen before it proposes slot `i+1`: it keeps
several Phase-2 rounds open at once (**pipelining**). A lost `Accept` or `Accepted` leaves a
round open with no quorum. paros heals it as frankenpaxos and Compartmentalized Paxos do: the
leader never sends an `Accept` again, and a log that stalls gets a **new round**, whose Phase 1
finds every vote and proposes the slot again ([frankenpaxos core §Recover]). The file
name keeps its old name, so links stay valid.

## 1. Problem

One round trip per command, in series, caps throughput at one command per round trip. Pipelining
lifts the cap, at two costs:

- A message loss leaves a round open while later rounds close. Something must get it chosen, or
  the log stops at that slot: replicas apply in slot order.
- A leader crash can leave **gaps**: slots below the leader's frontier that no quorum accepted.
  [PMS §3]: a leader `α` commands ahead can leave a gap of up to `α−1` commands.

## 2. Model

The Multi-Paxos model ([multi-paxos-log.md](multi-paxos-log.md) §2). Messages are lost,
duplicated and reordered. A round is identified by `(slot, ballot)` and carries one command.

## 3. Roles and state

| Role | State | Durable? |
|---|---|---|
| Leader (`Rounds`, `proposer/rounds.rs`) | one open `Round` per in-flight slot: ballot, command, the accept tally, the column (grid), the proxy (if delegated) | no |
| Any node (`RecoverClock`, `node/recover.rs`) | the first unchosen slot it last saw and the ticks it has waited there | no |
| Acceptor | its accepted record per slot | yes |

paros tracks **slots**, not followers. etcd-raft keeps one `Progress` per follower with an
inflight window ([etcd-raft replication §2–§3]); paros has no per-follower window. A round
closes when a Phase-2 quorum accepts it, whoever is in that quorum.

## 4. Normal flow

1. The leader opens a round for each new command at `next_slot` and sends its `Accept`s at
   once (`start_accept_round`). It does not wait for earlier rounds.
2. The rounds close in any order, each with its own Phase-2 quorum (`try_decide`).
3. Nothing is sent again. On each `tick`, a node whose log stalls (a gap in its chosen log, or a
   leader with an open round) counts the ticks at the same first unchosen slot. The count
   starts again with each leadership of the node, so the rounds of a new leader get a full
   timeout. A tick counts only when no data moves on the links to the peers that the node waits
   for, and on the disks of those peers: an `Accept` that a slow link still carries, or whose vote a
   slow disk still writes, is late, not lost (`node/links.rs`, D22 of
   [`paper-departures.md`](../../design/paper-departures.md)).
4. After one election timeout at the same slot, a follower sends `Message::Recover` to its
   leader, and a leader opens a new round at a fresh ballot (`recover_by_new_round`).
5. The new round's Phase 1 reports the vote of the open slot, and the leader proposes it again.
   An acceptor that accepted the same command at the old ballot accepts it at the new one.

```mermaid
sequenceDiagram
    participant L as Leader
    participant A1 as Acceptor 1
    participant A2 as Acceptor 2
    L->>A1: Accept(1.0, 7, w7)
    L->>A2: Accept(1.0, 7, w7)
    L-xA1: Accept(1.0, 8, w8) (lost)
    L-xA2: Accept(1.0, 8, w8) (lost)
    A1->>L: Accepted(1.0, 7)
    Note over L: slot 7 chosen; slot 8 open
    Note over L: one election timeout at slot 8: a new round
    L->>A1: Prepare(2.0)
    L->>A2: Prepare(2.0)
    A1->>L: Promise(2.0)
    A2->>L: Promise(2.0)
    L->>A1: Accept(2.0, 8, w8)
    L->>A2: Accept(2.0, 8, w8)
    A2->>L: Accepted(2.0, 8)
    Note over L: slot 8 chosen at the new ballot
```

## 5. Recovery flow

- **A lost `Accept` or `Accepted`.** One election timeout later the leader opens a new round. A
  follower that saw the gap sends `Recover`, which makes the leader do the same; the leader
  ignores a `Recover` below its own first unchosen slot, because it knows that slot chosen, and
  the follower learns it from a peer (catch-up). A slot that the leader's repair probe holds
  (CTRL Case 3) gets no new round either: the probe decides it, or the repair timeout resigns
  the leader.
- **A dead acceptor of a grid column or a dead proxy leader.** The new ballot gives each slot the
  next pair of proxy leader and column: at round `n`, slot `s` goes to the pair `k = s + n`,
  proxy `k mod p` and column `(k / p) mod cols` (`AcceptorConfig::proxy_of`, `column_of`). In
  `p * cols` rounds a slot meets every pair, so it meets the pair that is up
  ([`specs/tla/grid-recover/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/grid-recover/)). The
  leader hands no slot to a proxy leader that is behind and none to a late column, in every other
  round; in the rounds between them the pairs above stand (`node/proxies.rs`, `node/columns.rs`). With no
  proxy leader it skips a late column in every round.
- **A leader crash with a pipeline open.** Slots below the frontier can be undecided while a
  higher slot is decided. That is the #54 hole: the next leader's Phase 1 re-proposes what a
  quorum reports and fills the rest with `Noop` (election card).

## 6. Why it is safe

Each slot is its own single-decree instance, so pipelining changes nothing per slot. The new
round is an ordinary ballot: its Phase 1 meets every Phase-2 quorum, so it finds any value that
could have been chosen and proposes that value again ([PMMC §2] **C1**: one ballot proposes one
command per slot). frankenpaxos does not read the `Recover` slot at all: "running Phase 1 at all
is what fixes it" ([frankenpaxos core §Recover]). paros reads it only to ignore a `Recover`
that names a slot the leader knows chosen.

## 7. Liveness

- The new round is the only repair for a lost Phase-2 message. With it off (the sim mutant
  `NoRecover`), a lost `Accept` stalls the log forever under a stable leader.
- The gap fill ([PMS §3]: fill gaps with no-op) is the liveness repair for the leader that
  crashed with a pipeline open. Without it, a hole freezes the chosen prefix on every replica.
- frankenpaxos moves a counter one proxy for each `Phase2a` (our reading of `getProxyLeader`). When a round proposes the same
  slots again, the counter can give the lowest open slot the same down proxy at every round, so
  paros keys the pair on `slot + round` instead: D1 of
  [`paper-departures.md`](../../design/paper-departures.md).

## 8. Costs

- Throughput: the leader opens a new round without waiting for the last one to close, so a
  round trip no longer bounds it.
- A loss costs one election timeout and one Phase 1. A re-send would cost less time on a lossy
  link, but it keeps the round in its column and its proxy, so a dead acceptor or a dead proxy
  would stall it.

## 9. In paros

| What | Where |
|---|---|
| The recovery clock, `Recover`, the new round | `paros-consensus/src/node/recover.rs` |
| The clock that stands while data moves | `paros-consensus/src/links.rs`, `paros-consensus/src/node/links.rs` |
| The pair of a slot at a round | `paros-consensus/src/membership/acceptor_config.rs`: `column_of`, `proxy_of` |
| The open rounds | `paros-consensus/src/proposer/rounds.rs` |
| The message | `paros-consensus/src/contract/message.rs`: `Message::Recover` |

**Judges today:**

- `consensus-sim`'s liveness judge (`Cluster::converged`): once the faults stop, one leader
  stands with no open round. Its control is `Mutant::NoRecover`.
- The walk reach `RECOVER_ROUND` and the core probes of `node/recover.rs`; the coverage gate
  judges every core probe.
- The Phase-2 oracles `ONE_VALUE` and `ONE_PROPOSAL` (`oracle/ledger.rs`).
- [`specs/tla/grid-recover/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/grid-recover/): every replica learns every slot with one acceptor and one proxy down
  and one lost message, with controls for the frankenpaxos counter, a fixed pair and no
  learning from a peer.

**Divergences from the sources:**

- The pair of a slot is `slot + round`, not a counter per `Phase2a` (§7). The paper is silent on
  the choice; `grid-recover/` checks it.
- The clock of a new round counts only silence, where frankenpaxos has a fixed timer: D22.
- A leader opens a new round on its own clock when one of its rounds stalls, not only on a
  replica's `Recover`, so a lone write with no replica behind it heals too.
- [PMS §3] bounds the pipeline by `α`. paros has no `α`: a reconfiguration is a round change
  ([reconfiguration](reconfiguration.md)), so the core does not bound how many rounds are open.

## 10. Pitfalls

- **The #54 hole.** A lost `Accept` plus a leader crash leaves an undecided slot below a decided
  one. The gap fill closes it.
- **A new round on the same pair.** A pair rule that does not move with the round would send the
  slot back to the dead column or proxy at every round.
- **A new round while the old one is on its way.** On a slow link a large value outlasts an
  election timeout. A new round then puts one more copy of it behind the first, ends before its own
  copy arrives, and the link carries old rounds for ever. So the clock stands while data moves.
- **A `Recover` below the leader's chosen slot.** A new round there finds nothing to propose;
  the follower must learn the slot from a peer, so the leader ignores it.

## 11. Relatives

- [Multi-Paxos log](multi-paxos-log.md): the rounds that pipelining keeps open.
- [Election, P2c merge and gap fill](election.md): the Phase 1 that a new round runs.
- [Catch-up](catch-up.md): the repair for a `Commit` lost after a round closed.
- [Proxy leaders](proxy-leaders.md) and [grid quorums](grid-quorums.md): the pair a slot moves to.

## 12. Sources

- [PMS] *Paxos Made Simple*: `docs/references/papers/paxos-made-simple/transcript.md` §3
  (pipelining by `α`, gaps of up to `α−1`, no-op fill).
- [PMMC] *Paxos Made Moderately Complex*:
  `docs/references/papers/paxos-made-moderately-complex/transcript.md` §2 (commanders, C1).
- [frankenpaxos core §Recover]: `docs/references/frankenpaxos/03-multipaxos-core.md` (the
  replica's `Recover` timer, `Leader.handleRecover` runs Phase 1).
- [etcd-raft replication §2–§3]: `docs/references/etcd-raft/replication.md` §2 (progress
  states), §3 (the inflight window).

[PMS §3]: ../../references/papers/paxos-made-simple/transcript.md
[PMMC §2]: ../../references/papers/paxos-made-moderately-complex/transcript.md
[frankenpaxos core §Recover]: ../../references/frankenpaxos/03-multipaxos-core.md
[etcd-raft replication §2–§3]: ../../references/etcd-raft/replication.md

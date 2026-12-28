# Proxy leaders

Group: Compartmentalization. Status: verified 2026-12-15 (#1788 (C2 proxy leaders)).

A Multi-Paxos leader has two jobs: it **sequences** commands into slots, and it **broadcasts**
each slot's `Accept`, folds the `Accepted`s and emits the `Commit`. Only the first job must be
serial. A **proxy leader** takes the second job: the leader sends one delegated `Accept` per
command to a proxy, and the proxy runs the Phase-2 fan-out and fold ([SRSM §3.1]). A proxy
contributes nothing to the decision, so moving it cannot break agreement. In paros the proxy is
`ProxyLeader` (#142, #1788): the proxy leader of frankenpaxos, with one round for each
(slot, ballot), no timer, and no state that survives a crash.

## 1. Problem

To process one command the leader sends and receives at least `3f + 4` messages: the client's
message, `f + 1` `Phase2a`, `f + 1` `Phase2b`, `f + 1` to the replicas ([SRSM §3.1]). The
acceptors process two. The leader is the bottleneck, and a second leader is not allowed: there
is one sequencer.

## 2. Model

The Multi-Paxos model ([multi-paxos-log.md](multi-paxos-log.md) §2), plus a tier of proxies.
A proxy is neither an acceptor nor a replica; it votes on nothing and orders nothing. It can
crash at any time and reboots **empty**.

## 3. Roles and state

| Role | State | Durable? |
|---|---|---|
| Leader | a **delegated** `Round` per slot it handed out: the proxy, no votes | no |
| Proxy (`ProxyLeader`) | for each ballot it was handed: the configuration its delegations carried, the leader, one pending `Round` per delegated slot, the slots it decided; and the highest chosen watermark it heard | no: no `HardState`, no `WriteOp`, no storage seam |
| Acceptor | unchanged: it accepts a proxy's `Accept` as a leader's | yes |

A proxy's tally is the same `Rounds` the `Proposer` embeds, and its decision is the same
predicate, `AcceptorConfig::has_phase2_quorum_in`: there is no second Phase-2 kernel (the
`proxy_leader.rs` module doc).

## 4. Normal flow

1. The leader at round `n` allocates slot `s` and picks the proxy of the pair `s + n`:
   `ProxyId((s + n) % proxy_count)` (`AcceptorConfig::proxy_of`), or another one when that one is behind (`ColocatedNode::pick_proxy`), unless the driver names one (`Delegation::To`) or keeps the round on the
   leader (`Delegation::Colocated`).
2. It sends the proxy one `Accept` whose `reply_to` names the proxy and whose `leader` names
   itself. On a matchmaker deployment the delegation also carries `C_b`, because a proxy takes
   part in no Phase 1. On a grid it carries the column that the leader picked
   (`Message::Accept::column`), because only the leader hears which acceptors answer. Every delegation also carries the leader's chosen watermark
   (`Message::Accept::chosen`): the proxy forgets each round below it. The leader also sends
   its beat (`Heartbeat`) to each proxy: its commit index forgets the rounds at or below it.
3. The proxy opens the round and fans the same `Accept` out to the slot's addressees
   (`phase2_addressees`, the column of the delegation on a grid), `reply_to` still naming itself.
4. Each acceptor answers `Accepted` to the proxy. The proxy folds only an addressee's answer, at
   the round's ballot and command.
5. A Phase-2 quorum decides the round: the proxy emits `Commit { from: Party::Proxy(me), .. }` to
   every learner and marks the round done. A delegation of a round that is pending or done is
   ignored, as in frankenpaxos.

```mermaid
sequenceDiagram
    participant L as Leader
    participant P as Proxy leader
    participant A1 as Acceptor 1
    participant A2 as Acceptor 2
    participant R as Learners
    L->>P: Accept(b, 7, w), reply_to = P
    P->>A1: Accept(b, 7, w)
    P->>A2: Accept(b, 7, w)
    A1->>P: Accepted(b, 7)
    A2->>P: Accepted(b, 7)
    Note over P: Phase-2 quorum: slot 7 chosen
    P->>R: Commit(b, 7, w) (the leader is a learner too)
```

The leader of the paper now handles two messages per command, not `3f + 4` ([SRSM §3.1]). The
leader of paros handles three as proposer and learner, and its node also votes (D17 of
[`paper-departures.md`](../../design/paper-departures.md)).

## 5. Recovery flow

- **A `Nack`.** An acceptor promised above the round's ballot. Its `Nack` goes to the leader
  that the `Accept` names, never to the proxy, and the leader steps down by the ordinary rule
  (frankenpaxos: the acceptor sends its `Nack` to the leader). The proxy's round stays
  pending and decides nothing.
- **A lost vote, a lost `Accept` or a lost `Commit`.** The proxy has no timer and sends nothing
  again ([SRSM §3.1], frankenpaxos). A follower node whose log stalls sends `Recover` to the
  leader, and the leader whose own log stalls does the same for itself: it opens a new round
  (`node/recover.rs`). The new round gives the slot the next proxy, by
  the pair rule and past one that is behind ([pipelining and recovery](pipelining-and-resend.md)).
- **A proxy that crashed or never answers.** The same: the leader never sends a round again,
  and a stalled log asks for a new round. Liveness is the leader's, never a proxy's. The next
  slots skip that proxy: a proxy answers each beat of the leader (`ProxyHeartbeatAck`), and the
  leader hands no round to one while another one answered a newer beat. It gets slots again once
  it answers the newest beat too. The answer also says if the links of the proxy carry data, so that
  the leader does not open a new round while a large value is on its way from the proxy to the
  acceptors (D22). The leader skips in every other round, so
  that a slot also gets past a proxy that answers first and reaches no acceptor (`node/proxies.rs`, D14 of [`paper-departures.md`](../../design/paper-departures.md)).
- **A proxy whose machine is gone for good.** The journal gives its index to another machine, with
  a higher generation (D21 of [`paper-departures.md`](../../design/paper-departures.md)). The new
  proxy starts empty, as after a crash, and the proxy count and the pair rule do not change. Its
  messages carry its address, so an acceptor whose list is old still answers it.
- **A round that never decides.** It stays pending until a delegation or a beat carries a
  chosen watermark above its slot, until a later ballot reaches the proxy, or until the proxy
  crashes. Forgetting is not a decision: no `Commit`.
- **A new leadership.** A delegation or a beat at a higher ballot forgets every round of the
  lower ballots: the higher ballot won Phase 1, so its leader recovers whatever those rounds
  could still choose. A delegation or a beat below the highest ballot is ignored, so only the
  leader of the highest ballot moves the watermark, with what it knows chosen. A proxy holds the rounds
  of one ballot only. A recovery round and a CTRL repair round are delegated like any other
  round, except a round inside the leader's own chosen prefix (a repair of its own rotted copy):
  that one runs colocated, because a proxy that holds the leader's watermark would ignore it. A
  round under the open fence of a move runs colocated too, so that the leader holds its decision
  (D10 of [`paper-departures.md`](../../design/paper-departures.md)).

## 6. Why it is safe

A chosen value is still exactly what a Phase-2 quorum durably accepted at one ballot; the proxy
only observes that quorum and announces it ([SRSM §3.1]; frankenpaxos §3(b): it adopts no
round). Every choice around it is safe:

- which proxy runs a round, or the leader itself: two fan-outs of one `(slot, ballot, command)`
  are P2b-idempotent, so two verdicts can only agree (the `Delegation` doc);
- ignoring a delegation or forgetting a round: it only stops this proxy folding it, as a crash
  does. A proxy never opens a forgotten round again: a delegation below its highest ballot, or
  below the watermark at a ballot whose leader taught the watermark, is ignored;
- the round is judged over the configuration its delegation carried, as a leader's is; the
  proxy keeps no belief of its own.

The `proxy-leaders` walk of `consensus-sim` runs real `ColocatedNode`s and `ProxyLeader`s over a
lossy, reordering, duplicating network, with proxies and nodes crashing. Its oracles check at
most one value per slot (`ONE_VALUE`) and that every `Commit` is backed by a Phase-2 quorum of
durable accepts at one ballot (`COMMIT_BACKED`), and each run is trace-checked against
[`specs/tla/node/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/) (`ProxyLeaderTrace.tla`; the mutant `KeepProxyRounds` is refused there).

The TLA+ model [`specs/tla/proxy-leader/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/proxy-leader/) (#1188 (rework 2.9), #1788) checks the same rule over
every state of a small deployment, with a reconfiguration, a new leader, rounds of several
ballots side by side, the watermark that forgets rounds and a proxy crash: each `Commit` is
backed by a Phase-2 quorum of the configuration that the delegation carried. A proxy that
counts a round over the configuration of the first delegation it took commits a value that no
quorum chose (controls `code_belief` in `proxy-leader/` and `proxy_belief` in [`specs/tla/node/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/)).

## 7. Liveness

- Proxies are embarrassingly parallel: add them until they are not the bottleneck ([SRSM §3.1]).
- A dead proxy costs up to three new rounds: the last one skips it and recovers the slots that it
  held. It leaves no stuck slot, while at least one proxy lives (the paper deploys `f + 1`
  proxies, [SRSM §3.1]).
- More machines shorten the expected time to `f` failures ([SRSM §3.1]); a proxy's failure costs
  only latency, because a stalled node's `Recover` opens a new round, which goes to the next proxy, or
  in the rounds that skip to one that is not behind.
- The watermark gate costs no round: a proxy takes a watermark only from the leader of its
  highest ballot, so a delegation that the gate ignores is a copy of a round that its own leader
  knows chosen ([`specs/tla/proxy-leader/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/proxy-leader/), `Learned`, with the control `live_stale`).

## 8. Costs

- One extra message delay per command: leader → proxy → acceptors → proxy → learners.
- The leader's load drops from `3f + 4` to 2 messages per command ([SRSM §3.1]).
- In the paper's evaluation, Compartmentalized MultiPaxos reached about 150,000 commands/s
  unbatched against about 25,000 for MultiPaxos, with 10 proxy leaders ([SRSM §8.1]).

## 9. In paros

| What | Where |
|---|---|
| The proxy's state machine | `paros-consensus/src/proxy_leader.rs`: `ProxyLeader`, `step`, `ready`, `pending_rounds`, `is_done` |
| The leader's delegation | `paros-consensus/src/node.rs`: `Delegation`, `ColocatedNode::propose_in`; `membership/acceptor_config.rs`: `proxy_of`; `node/recover.rs`: the new round on a stalled log |
| The proxy for a slot | `paros-consensus/src/membership/ids.rs`: `ProxyId`, `ProxyId::of` |
| The proxy leaders that answer | `paros-consensus/src/node/proxies.rs`: `pick_proxy` |
| The walk | `consensus-sim`: the flavors `proxy-leaders` and `lost-proxy` (a proxy leader that is down, slow or cut from the acceptors under steady writes), the oracles `ONE_VALUE` and `COMMIT_BACKED`, the trace check [`specs/tla/node/ProxyLeaderTrace.tla` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/ProxyLeaderTrace.tla) |
| The TLA+ model | [`specs/tla/proxy-leader/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/proxy-leader/) (#1188 (rework 2.9), #1788): a `Commit` only on a Phase-2 quorum of the configuration that the delegation carried |
| The journal | `paros-journal/src/task/proxy_leader.rs`: `run_proxy_leader`; `JournalConfig::with_proxy_leaders` (zero, or two or more: a journal runs no proxy leader alone); a node sends a delegated `Accept` to the address of its proxy, and a proxy leader's packets reach a node as `Packet::FromProxy`; `task/node/counted.rs` gives the core the count at each boot, because the format marker records none (#1868 (deploy the Compartmentalized roles), step 1) |
| The old driver | `paros-roles/src/proxy_leader.rs` at the tag `v0.2.0-alpha.1`: `run_proxy`; a machine runs the proxy of each `Role::ProxyLeader` booking the registry holds for it (PR #775 (machine proxy leaders), #765 (machines serve the booked proxy leaders and replicas)) |

**Judges today:**

- The model [`specs/tla/proxy-leader/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/proxy-leader/) and the trace spec [`specs/tla/node/ProxyLeaderTrace.tla` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/ProxyLeaderTrace.tla).
- `consensus-sim`'s flavors `proxy-leaders` (`Flavor::proxies`, the proxy's own judge),
  `compartments` (proxies on a grid) and `disk-faults-proxies` (the colocated repair), with the
  walk sites "cluster: a proxy leader committed a slot", "cluster: a proxy leader ignored a
  duplicate delegation", "cluster: a proxy leader ignored a delegation", "cluster: a proxy
  forgot rounds below a watermark or a ballot" and "cluster: a proxy crashed with rounds open".
- `COMMIT_BACKED` and `ONE_PROPOSAL` (`oracle/ledger.rs`). `Mutant::KeepProxyRounds` (a crashed
  proxy kept running with its rounds) passes the oracles and is refused by the trace check.
- `PROXY_FORGETS` (`consensus-sim/src/cluster.rs`), on each delegation and beat that a proxy gets:
  once the leader of its highest ballot reaches the watermark, no round below it stays open. Its
  control is `Mutant::ProxyKeepsRound`.
- `STEADY_LEADER`, `PROXY_SERVES` and `WRITES_ADVANCE` (`consensus-sim/src/cluster/steady.rs`), on
  the walk `lost-proxy`. Their controls are `Mutant::DeafToProxies` and `Mutant::PromptBeats`,
  `Mutant::DeafToReturned`, and `Mutant::FirstTakesAll`.
- journal-sim draws zero, two or three proxy leaders on each seed, in the stateless group
  (`Random` faults), and its judges ask each one to run in the quiet tail; the mark
  "paros-journal: a proxy leader runs the Phase 2 of a slot" must be reached. The example
  `proxy_leaders` of paros-journal runs one journal with two.
- Core probes of `proxy_leader.rs` ("proxy: a duplicate delegation of a pending round is
  ignored", "proxy: a re-delegation of a slot it already decided is ignored", "proxy: a delegation below
  its highest ballot is ignored", "proxy: a delegation below the watermark is ignored", "proxy:
  a watermark forgets rounds", "proxy: a later ballot forgets the rounds of the lower ones").

**Divergences from the sources:**

- The departures from SRSM are in [`paper-departures.md`](../../design/paper-departures.md):
  the proxy of a round follows the slot and the round, and the driver may name another (D1), a
  proxy forgets rounds (D3), a delegation carries its configuration (D4), some rounds run
  on the leader (D10), the leader skips a proxy that is behind (D14), a proxy tells every
  node, the leader included (D17), and a proxy moves to another machine under its index (D21).
- frankenpaxos's proxy sends to a thrifty `f + 1` subset. paros's proxy addresses the whole
  column or membership (D16).
- On plain Multi-Paxos the proxy count is zero, and the wire carries exactly the plain
  deployment's messages.

## 10. Pitfalls

- **A round of a dead leadership.** Before the rule "the highest ballot handed is the leadership
  it works for", a round of a superseded leadership stayed open at a proxy for ever (model
  checker, seed 20 of the first run; the `proxy_leader.rs` module doc).
- **A round no `Commit` reaches.** A proxy is not a learner, so a round that another round
  decided stays pending at its proxy. The chosen watermark of a later delegation or beat
  forgets it.
- **A round of a deposed leader.** A leader that lost its leadership delegates no more, so no
  watermark of its ballot ever passes its last rounds. The next leader's beat or delegation at a
  higher ballot forgets them (a reconfiguration walk of `consensus-sim` found a proxy that held
  them for ever).
- **A proxy with a belief.** A proxy that judged an old round over the configuration of the
  latest ballot it heard committed a value that no quorum chose ([`specs/tla/proxy-leader/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/proxy-leader/),
  control `code_belief`). A round is judged over the configuration of its own delegation.

## 11. Relatives

- [Pipelining and recovery](pipelining-and-resend.md): the new round that moves a slot to the next pair.
- [Grid quorums](grid-quorums.md): a proxy fans out to one column.
- [Batchers and unbatchers](batchers.md): the other leader bottleneck.

## 12. Sources

- [SRSM] Whittaker et al., *Scaling Replicated State Machines with Compartmentalization*:
  `docs/references/papers/scaling-rsm-compartmentalization/transcript.md` §3.1
  (Compartmentalization 1), §8.1 (latency and throughput).
- frankenpaxos: `docs/references/frankenpaxos/04-compartmentalization.md` §3 (the `ProxyLeader`,
  the keystone).

[SRSM §3.1]: ../../references/papers/scaling-rsm-compartmentalization/transcript.md
[SRSM §8.1]: ../../references/papers/scaling-rsm-compartmentalization/transcript.md

# Proxy leaders

Group: Compartmentalization. Status: verified 2026-10-31.

A Multi-Paxos leader has two jobs: it **sequences** commands into slots, and it **broadcasts**
each slot's `Accept`, folds the `Accepted`s and emits the `Commit`. Only the first job must be
serial. A **proxy leader** takes the second job: the leader sends one delegated `Accept` per
command to a proxy, and the proxy runs the Phase-2 fan-out and fold ([SRSM §3.1]). A proxy
contributes nothing to the decision, so moving it cannot break agreement. In paros the proxy is
`ProxyLeader` (#142): a `Rounds` plus routing, and no state that survives a crash.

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
| Proxy (`ProxyLeader`) | the highest ballot it was handed, that ballot's configuration, one open `Round` per delegated slot, the rounds it closed | no: no `HardState`, no `WriteOp`, no storage seam |
| Acceptor | unchanged: it accepts a proxy's `Accept` as a leader's | yes |

A proxy's tally is the same `Rounds` the `Proposer` embeds, and its decision is the same
predicate, `AcceptorConfig::has_phase2_quorum_in`: there is no second Phase-2 kernel (the
`proxy_leader.rs` module doc).

## 4. Normal flow

1. The leader at round `n` allocates slot `s` and picks the proxy of the pair `s + n`:
   `ProxyId((s + n) % proxy_count)` (`AcceptorConfig::proxy_of`), unless the driver names one (`Delegation::To`) or keeps the round on the
   leader (`Delegation::Colocated`).
2. It sends the proxy one `Accept` whose `reply_to` names the proxy and whose `leader` names
   itself. On a matchmaker deployment the delegation also carries `C_b`, because a proxy takes
   part in no Phase 1 and hears no beat.
3. The proxy opens the round and fans the same `Accept` out to the slot's addressees
   (`phase2_addressees`, one column on a grid), `reply_to` still naming itself.
4. Each acceptor answers `Accepted` to the proxy. The proxy folds only an addressee's answer, at
   the round's ballot and command.
5. A Phase-2 quorum decides the round: the proxy emits `Commit { from: Party::Proxy(me), .. }` to
   every learner and closes the round.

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

The leader now handles two messages per command, not `3f + 4` ([SRSM §3.1]).

## 5. Recovery flow

- **A `Nack`.** An acceptor promised above the round's ballot. The proxy closes the round and
  relays the `Nack` to the leader, which steps down by the ordinary rule. A proxy never decides
  what a refusal means.
- **A lost vote.** On each beat the proxy re-fans-out its open rounds
  (`ProxyLeader::tick`). Skipping a beat is safe.
- **A proxy that crashed or never answers.** The leader never delegates a round again. When
  the log stalls for an election timeout, a new round opens (`node/recover.rs`, frankenpaxos's
  `Recover`), and its ballot gives the slot the next proxy ([pipelining and
  recovery](pipelining-and-resend.md)). Liveness is the leader's, never a proxy's. A duplicate
  delegation at an open round re-fans-out (P2b-idempotent).
- **A round no acceptor answers** (a slot every acceptor compacted past). The proxy evicts it
  after `Limits::proxy_retention` re-fan-outs (`ProxyLeader::tick` evicts it).
  Eviction is not a decision: no `Commit`.
- **A new leadership.** A delegation at a higher ballot closes every round of a lower one; a
  delegation below the proxy's ballot is ignored.

## 6. Why it is safe

A chosen value is still exactly what a Phase-2 quorum durably accepted at one ballot; the proxy
only observes that quorum and announces it ([SRSM §3.1]; frankenpaxos §3(b): it adopts no
round). Every choice around it is safe:

- which proxy runs a round, or the leader itself: two fan-outs of one `(slot, ballot, command)`
  are P2b-idempotent, so two verdicts can only agree (the `Delegation` doc);
- closing, refusing or evicting a round: it only stops this proxy folding it;
- the round is judged over the configuration it was opened against, as a leader's is.

The `proxy-leaders` walk of `consensus-sim` runs real `ColocatedNode`s and `ProxyLeader`s over a
lossy, reordering, duplicating network, with proxies and nodes crashing. Its oracles check at
most one value per slot (`ONE_VALUE`) and that every `Commit` is backed by a Phase-2 quorum of
durable accepts at one ballot (`COMMIT_BACKED`), and each run is trace-checked against
`specs/tla/node/` (`ProxyLeaderTrace.tla`; the mutant `KeepProxyRounds` is refused there).

The TLA+ model `specs/tla/proxy-leader/` (#1188 (rework 2.9)) checks the same rule over every
state of a small deployment, with a reconfiguration, a new leader and a proxy crash: each
`Commit` is backed by a Phase-2 quorum of the configuration that the round's `Accept` carried.
A proxy that counts over a configuration that it learned with no check, while its round stays
open, commits a value that no quorum chose (`specs/tla/node/`, control `proxy_belief`).

## 7. Liveness

- Proxies are embarrassingly parallel: add them until they are not the bottleneck ([SRSM §3.1]).
- A dead proxy costs a new round of the leader, never a stuck slot: the pair rule gives the slot
  the next proxy.
- More machines shorten the expected time to `f` failures ([SRSM §3.1]); a proxy's failure costs
  only latency, because a new round of the leader moves its slots to the next proxy.

## 8. Costs

- One extra message delay per command: leader → proxy → acceptors → proxy → learners.
- The leader's load drops from `3f + 4` to 2 messages per command ([SRSM §3.1]).
- In the paper's evaluation, Compartmentalized MultiPaxos reached about 150,000 commands/s
  unbatched against about 25,000 for MultiPaxos, with 10 proxy leaders ([SRSM §8.1]).

## 9. In paros

| What | Where |
|---|---|
| The proxy's state machine | `paros-consensus/src/proxy_leader.rs`: `ProxyLeader`, `step`, `tick`, `ready`, `delegator` |
| The leader's delegation | `paros-consensus/src/node.rs`: `Delegation`, `ColocatedNode::propose_in`; `membership/acceptor_config.rs`: `proxy_of`; `node/recover.rs`: the new round on a stalled log |
| The proxy for a slot | `paros-consensus/src/membership/ids.rs`: `ProxyId`, `ProxyId::of` |
| The walk | `consensus-sim`: the flavor `proxy-leaders`, the oracles `ONE_VALUE` and `COMMIT_BACKED`, the trace check `specs/tla/node/ProxyLeaderTrace.tla` |
| The TLA+ model | `specs/tla/proxy-leader/` (#1188 (rework 2.9)): a `Commit` only on a Phase-2 quorum of the round's own configuration |
| The driver | `paros-roles/src/proxy_leader.rs`: `run_proxy`; a machine runs the proxy of each `Role::ProxyLeader` booking the registry holds for it (PR #775 (machine proxy leaders), #765) |

The rows that name `paros-roles` point to code at the git tag `v0.2.0-alpha.1`: those crates were removed on 2026-11-19, and [`docs/archive/v0.2.0-alpha.1/`](../../archive/v0.2.0-alpha.1/README.md) has one recap per crate. The journal is designed again on the core with segments; the journal v1 of design A is at the git tag `journal-design-a`.

**Judges today:**

- The model `specs/tla/proxy-leader/` and the trace spec `specs/tla/node/ProxyLeaderTrace.tla`.
- `consensus-sim`'s flavors `Flavor::proxies` and `Flavor::compartments` (proxies on a grid), with the walk sites
  "cluster: a proxy leader committed a slot", "cluster: a leader took back a delegated round" and
  "cluster: a proxy crashed with rounds open".
- `COMMIT_BACKED` and `ONE_PROPOSAL` (`oracle/ledger.rs`). `Mutant::KeepProxyRounds` (a crashed
  proxy kept running with its rounds) passes the oracles and is refused by the trace check.
- Core probes of `proxy_leader.rs` and `node/phase2.rs` ("proxy: a leader takes a delegated round
  back on a grid column").

**Sim gates of the removed `paros-sim`** (at the tag `v0.2.0-alpha.1`, [recap](../../archive/v0.2.0-alpha.1/paros-sim.md); the paths below are in that crate). They judged the old service and are kept as history (paths: `paros-sim/src/audit/state.rs`):

- `"proxy: a Commit a proxy emits is backed by a durable Phase-2 quorum at one ballot"`.
- `"proxy: a proxy decides the command it was delegated"`.
- `"proxy: a slot is decided through a proxy leader"`, `"proxy: a leader takes a delegated round
  back"`.
- Driver sites (`paros-roles/src/node/draws.rs`, `paros-roles/src/proxy_leader.rs`): `"proxy: the
  driver overrides a round's proxy"`, `"proxy: the driver runs a round
  colocated on a proxied deployment"`, `"proxy: a proxy skips a re-fan-out beat"`.
- The stalled-proxy scenario: every proxy drops the acceptors' answers for the chaos window, and a
  leader that holds delegated rounds resigns and campaigns again (commit `89c223c`).

**Divergences from the sources:**

- [SRSM §3.1] sends each `Phase2a` to a randomly selected proxy, and frankenpaxos moves a
  round-robin counter. paros uses `(slot + round) % proxy_count`, because the core has no RNG
  and each new round must give a stalled slot the next proxy (`specs/tla/grid-recover/`); the
  driver may override it.
- frankenpaxos's proxy sends to a thrifty `f + 1` subset. paros's proxy addresses the whole
  column or membership.
- On plain Multi-Paxos the proxy count is zero, and the wire carries exactly the plain
  deployment's messages.

## 10. Pitfalls

- **A round of a dead leadership.** Before the rule "the highest ballot handed is the leadership
  it works for", a round of a superseded leadership stayed open at a proxy for ever (model
  checker, seed 20 of the first run; the `proxy_leader.rs` module doc).
- **A round no `Commit` reaches.** A proxy is not a learner, so a round the leader took back and
  decided itself stayed open until the beat re-sent it (model checker, seeds 20 and 87).
- **A round re-fanned-out for ever.** A slot every acceptor compacted past is never answered.
  `Limits::proxy_retention` bounds the retention.
- **Mutation survivors.** `Round::column -> None`, `Rounds::close_below -> vec![]` and
  `Rounds::stalled -> vec![]` survived the mutation hunt until the stalled-proxy scenario (#341,
  commit `89c223c`).

## 11. Relatives

- [Pipelining and recovery](pipelining-and-resend.md): the new round that moves a slot to the next proxy.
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

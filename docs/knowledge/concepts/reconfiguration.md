# Reconfiguration as a round change and the stored configuration

Group: Reconfiguration. Status: verified 2026-12-15.

A configuration is **bound to a ballot and never edited**. To change the acceptor set, the leader
moves to the next step of its ballot with the new configuration: it matchmakes `(b⁺, C_new)`,
where `b⁺` is `b` with its step plus one ([MMP §3.6]), and leads at `b⁺` under `C_new` with no
Phase 1 on `C_new` (Phase 1 bypassing, [MMP §4.4]). A leader that may not move opens a fresh
ballot, runs Phase 1 over every configuration in `H_b'`, and leads at `b'` ([MMP §4.3]). The configuration
**in force** is a fact the matchmakers hold: the highest-ballot **reconfiguration** registration
a matchmaker quorum holds. What a node believes is only a belief. The configuration of a
campaign comes from outside the protocol ([MMP §4.2]): a node campaigns with the configuration it
stores, which the owner (the journal controller) orders, and never asks the matchmakers first.

## 1. Problem

Editing the acceptor set under a live ballot breaks every quorum tally in flight, and it makes the
registry's `ballot → configuration` map a lie (the `node/reconfigure.rs` module doc). A log-based
reconfiguration chooses the next configuration at a log index, and needs a window `α` of
commands it can run ahead ([MMP §5]). With matchmakers, a reconfiguration is a round change: no
log entry, no window. That leaves two questions: which configuration is in force, and which
configuration does a node that rebooted campaign with?

## 2. Model

- The Matchmaker Paxos model ([matchmaking.md](matchmaking.md) §2).
- The configuration choice is orthogonal: an operator, or paros's tenant coordinator, asks the
  leader for `C_new` ([MMP §4.2]).
- A node's belief (`acceptors`, `last_member_ballot`) is volatile, but the last configuration it
  heard or was ordered is durable (`WriteOp::StoredConfig`); a node that stores none starts from
  the bootstrap configuration.
- A configuration may name the **endpoint** of each member (`AcceptorConfig::endpoint`): opaque
  bytes that the deployment above the core reads as an address. The matchmakers store them with
  the configuration, so a node that learns a configuration learns how to reach its members, and a
  machine that joins under a new id needs no fixed pool (#1869 (pool refills)). The core never
  decides on an endpoint; two configurations that differ only in an endpoint differ.

## 3. Roles and state

| Role | State | Durable? |
|---|---|---|
| Leader | the configuration bound to its ballot | in the registration, at the matchmakers |
| Matchmaker | each registration's kind: `Belief` (an ordinary campaign) or reconfiguration | yes |
| Node | its belief: the configuration it thinks is in force, the ballot that belief is bound to | no |
| Node | its stored configuration: the last one it heard or the owner ordered | yes |

## 4. Normal flow

1. The client or the owner asks the leader `Reconfigure(C_new)` (`ColocatedNode::reconfigure`).
   A deployment without matchmakers refuses it.
2. A settled leader at `b` (`may_bypass_phase1`: its Phase 1 won, its recovery done, no gap in
   its log, no promise above `b`) registers `(b⁺, C_new)` as a **reconfiguration** at a
   matchmaker quorum. It keeps leading at `b` and proposes on `C_old` meanwhile.
3. Each matchmaker of that quorum records `(b⁺, C_new)`. From now on the reconfiguration is
   honored: quorum intersection puts it in every later campaign's histories, until a GC floor
   rises above it.
4. At the matchmaker quorum the leader switches to `b⁺`. It proposes each open round of `b` again
   at `b⁺`, and sends every new round to `C_new`, with no Phase 1: no ballot lies between `b` and
   `b⁺`, so a Phase 1 of `b⁺` would read only the values of `b`, which the leader holds.
5. **The fence.** The leader sends `Prepare(b⁺)` to each other configuration of the histories,
   `C_old` included, and holds every decision at `b⁺` until a Phase-1 quorum of each promised.
   Then the held slots are decided, and the GC of the old configurations opens.
6. A leader that `C_new` removed drives the change to completion. Then it refuses each new batch,
   waits for its open rounds and resigns, so an ordinary election puts leadership inside `C_new`.

A leader that may not move becomes a candidate at a fresh ballot `b' > b` instead: it abandons its
open rounds, registers `(b', C_new)`, runs Phase 1 over every configuration in `H_b'` and
`C_new`, recovers, and leads at `b'`.

```mermaid
sequenceDiagram
    participant L as Leader (b, C_old)
    participant M as Matchmakers (a quorum)
    participant O as C_old acceptors
    participant N as C_new acceptors
    Note over L: Reconfigure(C_new): goes on proposing at b
    L->>M: MatchA(b⁺, C_new), a reconfiguration
    L->>O: Accept(b, s, v)
    M->>L: MatchB(H = {C_old})
    Note over L: lead at b⁺ under C_new, no Phase 1
    L->>N: Accept(b⁺, s, v), open rounds of b again, new rounds
    L->>O: Prepare(b⁺), the fence
    O->>L: Promise quorum of C_old
    Note over L: the held decisions at b⁺ land; GC opens
```

A node in `C_new` and not in `C_old` needs no warm-up: the first message of `b⁺` it gets is an
`Accept`, the leader's heartbeat names the configuration, and the node heals its log by catch-up
and `TrimmedTo` ([MMP §4.3]).

## 5. Recovery flow

- **The leader dies mid-change.** If the registration reached a matchmaker quorum, the change is
  honored: the next campaign's histories name it. If not, it may be lost, as any proposal short of
  a quorum (the `node/matchmaking.rs` module doc).
- **A stale belief.** An ordinary candidate registers its belief and runs Phase 1 over every
  configuration of `H_b`, a later reconfiguration included. It does not abandon: any configuration
  is safe ([MMP §3.3]), and choosing a configuration with a live quorum is the owner's job
  (#1779 (remove the membership probe)).
- **A reboot.** A node stores the last configuration it heard or that the owner ordered
  (`WriteOp::StoredConfig`, #1777 (campaign with the stored configuration)). A reboot campaigns
  with it and asks nothing first. A node that stores none campaigns with the bootstrap
  configuration (#1779).
- **The believed set is gone.** A reboot believes the bootstrap matchmaker set. After a
  handover moved the set and its old members shut down, no one in that set answers. So a
  campaign's re-ask also asks the pool members outside the set (#858 (boot from the cached
  registry)). An outsider's answer counts only when it is a `Generation` refusal that names a
  later generation. The node then learns that set.
- **Outside the stored configuration.** A node of the pool that its stored configuration leaves
  out still campaigns with it, as any proposer of the paper can. It waits two election timeouts,
  so that a member campaigns first, and a `Prepare` of its campaign does not restart the
  election clock of a member.

## 6. Why it is safe

A reconfiguration is a round change, so the safety argument is the matchmaking one
([MMP §3.3]): `H_b'` contains `C_old`, so Phase 1 at `b'` meets every Phase-2 quorum `C_old` used.
Nothing chosen under `C_old` is lost. Two overlapping reconfigurations are safe for the same
reason: with `R1 → C1` and `R2 → C2` both registered, `R2`'s Phase 1 covers `C1`. "Paxos safety is
the acceptors' quorums; configuration monotonicity is the matchmakers'" (the `node/matchmaking.rs`
module doc).

**Removed is not shut down.** A node in `C_old` and not in `C_new` keeps answering Phase 1 for
the ballots it took part in, because its `on_prepare` guard is pool-based, never
configuration-based. It may be shut down only after GC ([configuration GC](configuration-gc.md)).

## 7. Liveness

- Command issuance does not stop during a move: the leader proposes at `b` while it matchmakes,
  and at `b⁺` after the switch. Decisions at `b⁺` wait for the fence, one round trip to `C_old`.
  A move whose matchmaking or fence stays open for an election timeout ends the leadership
  (`tick_move`); the next campaign runs a full Phase 1. A campaign at a fresh ballot stops
  issuance for one matchmaking round trip plus one Phase 1 over `H_b'`. Both cost availability,
  never safety ([MMP §4.4] case analysis).
- A campaign needs a matchmaker quorum and a Phase-1 quorum of every configuration in `H_b'`.
  Choosing a `C_new` with a live quorum is the caller's job: the sim's workload asserts each
  configuration it asks for keeps one (`"reconfiguration: a requested configuration keeps a live
  quorum"`, `workload/reconfigure.rs`).
- A rebooted node that campaigns with a stale configuration registers it, and every later `H_b`
  covers it until the abandoned-ballot rule drops it (each registering owner promised the next
  candidate below its ballot) or GC forgets it. The owner orders a configuration with a live
  quorum, and the node stops registering the stale one.

## 8. Costs

- A move: a matchmaking round trip in the background, then one `Prepare` round trip to each old
  configuration before the first decision at `b⁺`. No leader change.
- A campaign at a fresh ballot: a matchmaking round trip and a Phase 1.
- [MMP §7.1]: new acceptors were active within 1 ms, and reconfiguring once per second changed
  median latency and throughput by less than about 4%.

## 9. In paros

| What | Where |
|---|---|
| The round change | `paros-consensus/src/node/reconfigure.rs`: `ColocatedNode::reconfigure`, `ReconfigureResult` |
| The move and the fence | `paros-consensus/src/node/reconfigure.rs` (`may_bypass_phase1`, `tick_move`), `paros-consensus/src/node/election.rs` (`bypass_phase1`, `on_fence_promise`), `paros-consensus/src/proposer/fence.rs` (`Fence`), `paros-consensus/src/node/phase2.rs` (the decision hold) |
| The round tuple `(r, id, s)` | `paros-consensus/src/types.rs`: `Ballot::step`, `Ballot::next_step` |
| The registration of a move | `paros-consensus/src/node/matchmaking.rs`; `paros-consensus/src/matchmaker/state.rs`: `RegistrationKind` |
| The stored configuration and the owner's order | `paros-consensus/src/node/reconfigure.rs`: `ColocatedNode::order_configuration`; `paros-controller` |
| The client | `paros-client/src/lib.rs`: `reconfigure`, `reconfigure_to` |
| Who asks in a cell | `crates/bin/parosd/src/controller/replace.rs`: the cell controller gives the seats of a silent machine to other machines; the journal controller (`paros-controller`) then reconfigures onto them |

**Judges today:**

- The model [`specs/tla/matchmaker/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/matchmaker/) (a reconfiguration as a round change), and the trace rules "a leader selects a second configuration" and "a candidate prepares over two configurations" (`cluster/trace/rules.rs`).
- The move: [`specs/tla/zero-stall/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/zero-stall/) (Phase 1 bypassing with the fence, the decision hold for the
  quorum reads, the GC after the fence; each rule with a control that fails without it), [`specs/tla/node-move/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node-move/) (`MoveOn` and `Cover` of [`specs/tla/node/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/), the model the
  trace specs extend), and the trace rules "the fence Phase 1 of a leader's move is covered" and
  "a leader asks for GC after its move".
- `consensus-sim`'s flavors `Flavor::reconfiguring` and `Flavor::reconfigured_compartments`, with
  the walk sites "cluster: a leader started a reconfiguration" and "cluster: a slot was chosen
  after a reconfiguration".
- `REMOVED_LEADER_ENDS` (`consensus-sim/src/cluster/removed.rs`), in the flavor
  `Flavor::removed_leader`: a client writes before every tick, and the leader that its own move
  removed still ends its leadership. Its control is `Mutant::UndrainedLeader`.
- Core probes of `node/election.rs` ("reconfiguration: a node outside its stored configuration
  campaigns", "election: an open retirement check holds the campaign").

**Divergences from the sources:**

- frankenpaxos keeps rounds `i` and `i + 1` live at once during the matchmaking
  (`Phase2Matchmaking`); paros keeps proposing at `b`, then carries the open rounds of `b` to
  `b⁺` at the switch (mode "carry" of [`specs/tla/zero-stall/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/zero-stall/)).
- [MMP §4.3] lets a leader select any new configuration. A paros leader refuses a
  reconfiguration onto a configuration that the matchmakers leave with no quorum because they
  hold its nodes retired (`ReconfigureRefusal::Retired`), and a node refuses such an order of
  the owner (#1692 (no leader after a check of a named node), [`specs/tla/retire-takeover/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/retire-takeover/); the
  [configuration GC card](configuration-gc.md) has the rule).
- Plain Multi-Paxos refuses every reconfiguration: it is a permanent configuration, not a
  transitional one.
- [MMP §4.3] lets a leader select any new configuration. A paros leader, and a node for an
  order of the owner, refuse a configuration that changes the size of the replica tier in force
  (`ReconfigureRefusal::TierChange`, #1976 (a learner that leaves the replica tier)): the core
  has no rule yet for a learner that leaves the tier (L35 in `docs/design/known-limits.md`).
- [MMP §4.3] puts no lower bound on the size of a new configuration. A paros journal node
  refuses a move onto fewer than three nodes (`ChangeRefusal::Replication`): a set of one or
  two nodes survives no failure, and a fault that a larger set allowed can leave such a set
  with no clean copy. A journal that runs on one node is a single journal, chosen by its first
  configuration, and it never moves.

The departures from Matchmaker Paxos that this card touches are entries of
[`paper-departures.md`](../../design/paper-departures.md): M6 (Phase 1 bypassing seals the old
configurations: the fence and the decision hold), D10 (the rounds the leader runs itself while the
seal is open) and M8 (a move open for an election timeout ends the leadership, and a leader that its own
reconfiguration removed refuses new batches, drains and resigns).

## 10. Pitfalls

- **Registering a rebooted belief.** A rebooted node campaigned and registered the bootstrap.
  Every later `H_b` then had to cover it: with `q1 = 5` over a five-node bootstrap and one member
  retired, no campaign could win (#173, commit `65ac850`). The stored configuration (#1777) keeps
  what the node heard across a reboot, and the owner orders a live configuration (#1778).
- **Outside, never asking again.** A reconfiguration that reached one matchmaker of three left the
  old members and the new members each believing themselves outside, and nobody campaigned
  (#270). Any node of the pool now campaigns with its stored configuration, a member or not.
- **Beliefs that decide.** "Adopt the newest registration" made two stale candidates re-adopt
  each other's beliefs for ever. No registration makes a campaign abandon now.

## 11. Relatives

- [Matchmaking and Phase 1 over every configuration](matchmaking.md): the round trip a
  reconfiguration runs.
- [Configuration GC and retirement](configuration-gc.md): when `C_old` may be shut down.
- [Matchmaker generations and handover](matchmaker-generations.md): reconfiguring the matchmakers.
- [Catch-up](catch-up.md): how a new member heals its log.
- [Election, P2c merge and gap fill](election.md): the recovery after Phase 1.

## 12. Sources

- [MMP] Whittaker et al., *Matchmaker Paxos: A Reconfigurable Consensus Protocol*:
  `docs/references/papers/matchmaker-paxos/transcript.md` §3.3, §4.2–§4.4, §6, §7.1.
- frankenpaxos: `docs/references/frankenpaxos/05-matchmaker-reconfiguration.md` §1 (the problem),
  §6 (stall avoidance by overlapping rounds).

[MMP]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §3.3]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §3.6]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §4.2]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §4.3]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §4.4]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §5]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §7.1]: ../../references/papers/matchmaker-paxos/transcript.md

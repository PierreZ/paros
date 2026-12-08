# Matchmaker generations and handover

Group: Reconfiguration. Status: verified 2026-10-31.

Matchmakers also fail and move, so the matchmaker set must change too. Matchmakers are idle while
a leader is stable, so their reconfiguration must be safe but need not be fast ([MMP §5]). paros
numbers each set as a **generation** `g`. A handover **stops** a quorum of `M_g`, **bootstraps**
the successor with the union of their registries above the maximum watermark, has `M_g`
**choose** the successor by single-decree Paxos, and **publishes** the chosen set. A stopped
matchmaker points late callers at its successor.

## 1. Problem

Two failures must be impossible: two matchmaker sets that both act as generation `g + 1` (a
candidate could matchmake at one and miss a registration at the other), and a successor that lacks
a registration a candidate completed at `g` (a configuration `H_b` must cover would be missing).
And the matchmakers of `g` must not keep registering after the successor took their state.

## 2. Model

- `M_g` is `2f + 1` matchmakers; matchmaker quorums and the decree's quorums are **majorities
  only** (root `AGENTS.md`).
- Matchmakers crash and restart from their disk. A wiped matchmaker never serves empty: a
  bootstrap member whose store has no format marker boots inactive, and a handover replaces it
  ([boot safety](boot-safety.md), #1670 (wiped matchmaker guard)).
- Any node may drive a handover, and two may run at once with different targets.

## 3. Roles and state

| Role | State | Durable? |
|---|---|---|
| Matchmaker (`generation.rs`) | its generation and phase (active, `Stopped`), the target that its first `Stop` named, a pending bootstrap, its decree acceptor record, the chosen successor once learned, the format marker | yes |
| Reconfigurer (`MatchmakerReconfigurer`) | the phase (`Idle`, `Stopping`, `Bootstrapping`, `Deciding`, `Publishing`), the stop answers, the reconstruction, the decree's proposer | no |
| Node | the matchmaker set it believes in force for its journal | learned from the wire |

## 4. Normal flow

1. **Stop.** The reconfigurer sends `Stop { g, target }` to every member of `M_g`. A stopped
   matchmaker freezes and keeps the target of its first `Stop` durably: it never registers
   again, and answers its registry, its watermark and its decree promise.
2. **Bootstrap.** At the `Stopped` that completes a quorum of `M_g` (f + 1 answers, [MMP §5]
   `StopB`), it reconstructs: `w` = the maximum watermark, `H` = the union of the histories
   at or above `w`. It sends `Bootstrap { g + 1, target, w, H }` to **every** member of the target
   and waits for all of them: a set is chosen only once fully initialized.
3. **Decide.** It runs single-decree Paxos with `M_g` as acceptors (`DecreePrepare`,
   `DecreeAccept`), at a ballot strictly above the decree round on the node's disk and above the
   stop quorum's maximum decree promise. If a competing proposal was already voted, P2c makes it
   propose that one.
4. **Publish.** It sends `Chosen { g, successor }` to `M_g ∪ successor`, until a quorum of each
   learned it. A successor member activates its pending bootstrap; an old member records the link
   and stays frozen.

```mermaid
sequenceDiagram
    participant R as Reconfigurer
    participant Old as M_g (a quorum)
    participant New as M_g+1 (all members)
    R->>Old: Stop
    Old->>R: Stopped(registry, w, decree promise)
    Note over R: w = max; H = union above w
    R->>New: Bootstrap(g+1, target, w, H)
    New->>R: ack (pending bootstrap durable)
    R->>Old: DecreePrepare / DecreeAccept(target)
    Old->>R: majority voted
    R->>Old: Chosen(g, successor)
    R->>New: Chosen(g, successor)
    Note over New: activate generation g+1
```

## 5. Recovery flow

- **The reconfigurer dies.** It holds no durable state. A later attempt, by this node or another,
  re-runs the steps: `Stop` is idempotent, the bootstrap is keyed by the proposed set, and the
  decree's votes are durable at `M_g`. The retry adopts what was chosen or completes what was
  started.
- **A node meets a frozen generation.** `Stopped { successor: None, target }` means a handover
  stalled mid-way. Any node that meets it finishes the handover: it starts a reconfigurer on the
  `target` that the member keeps (#1668 (named target in Stop, close at f+1)). A finish never
  picks a set of its own, so the set that the caller named is the set that is chosen. A leader
  meets it in a refused GC ack (`GcAck::stopped`, `GcStep::Frozen`).
- **A straggler.** A member that never heard `Chosen` is told again by any node that meets it:
  a candidate in the refusal of its registration, a stable leader in the refusal of its GC
  request (the leader campaigns for nothing, so it meets the member nowhere else).
- **A stalled handover.** After a stall budget the driver abandons it (`abandon`); a node that
  meets the frozen set finishes it.
- **A proposer at the old generation.** A frozen matchmaker refuses its registration and names the
  successor once one is chosen; the node adopts only a chosen set.

## 6. Why it is safe

[MMP Appendix B] extends the safety proof across matchmaker sets:

- **No lost registration.** Every completed registration of `g` reached a quorum of `M_g`, and so
  meets the stop quorum. The stopped registries are immutable when unioned, so the reconstruction
  carries it into `g + 1`.
- **One successor.** The decree serializes competing reconfigurers: the loser's Phase 1 sees the
  winner's vote and proposes it. `Chosen` is sent only from `Publishing`, entered only on a
  Phase-2 quorum, so the published successor is always the chosen set, never a proposal.
- **No ballot reuse.** A rebooted reconfigurer must never reuse a decree ballot of its earlier
  incarnation; the decree opens strictly above every stopped member's promise.
- **The fact survives.** The effective configuration and the watermark are carried into every
  successor generation ([configuration GC](configuration-gc.md)).

Every matchmaking message is fenced by generation, so a candidate can never mix answers of two
generations in one quorum.

## 7. Liveness

- A handover needs a quorum of `M_g` and **every** member of the target up.
- A frozen matchmaker refuses registrations until the successor is chosen, so campaigns wait
  during the handover; a stable leader does not notice ([MMP §7.3]).
- The handover reuses the shared `Proposer` and `Acceptor` over a one-slot log (`Decree`): there
  is no second Paxos kernel.

## 8. Costs

- Five round trips: stop, bootstrap, the decree's two phases, publish.
- [MMP §7.3]: reconfiguring the matchmakers had no effect on latency or throughput.
- A target member must store the whole reconstruction before the decree.

## 9. In paros

| What | Where |
|---|---|
| The matchmaker side | `paros-consensus/src/matchmaker/generation.rs`; `matchmaker/state.rs` (the successor link, the pending bootstrap) |
| The reconfigurer | `paros-consensus/src/matchmaker/reconfigurer.rs`: `MatchmakerReconfigurer`, `ReconfigurerPhase`, `start`, `abandon`, `ReconfigurerStep::Closed` |
| The decree | `paros-consensus/src/decree.rs`: `Decree<Id, V>` |
| The model checker | `paros-consensus/src/models/handover.rs` |
| The driver | `paros-roles/src/node/operator.rs`: `reconfigure_matchmakers`; `paros-roles/src/node/shared.rs` (the stall budget) |
| Who asks in a cell | `paros-coordinator/src/tenant/sets.rs`: places each tenant's set and moves it off a draining machine (#501) |

The rows that name `paros-coordinator`, `paros-roles` point to code at the git tag `v0.2.0-alpha.1`: those crates were removed on 2026-11-19, and [`docs/archive/v0.2.0-alpha.1/`](../../archive/v0.2.0-alpha.1/README.md) has one recap per crate. The journal is designed again on the core with segments; the journal v1 of design A is at the git tag `journal-design-a`.

**Judges today:**

- The models `specs/tla/handover/` (the named target, the close at f + 1, the finish, a lost
  store), `specs/tla/handover-chain/`, `specs/tla/handover-gc/`, `specs/tla/decree-restart/`
  (the decree round across a restart) and `specs/tla/generations/`, which traces the walks
  (`HandoverTrace.tla`).
- `consensus-sim`'s flavor `Flavor::handover` and `Action::Handover` (`cluster/handover.rs`),
  with the sites "cluster: a handover chose a new matchmaker set" and "cluster: a wiped bootstrap
  matchmaker booted inactive". `Mutant::ShrinkBootstrap` is refused by the trace check.
- A matchmaker serves one journal (#1430 (tenant catalog in the cell)), so a `Stopped` answer
  carries its whole registry and a `Bootstrap` the whole rebuilt one.

**Sim gates of the removed `paros-sim`** (at the tag `v0.2.0-alpha.1`, [recap](../../archive/v0.2.0-alpha.1/paros-sim.md); the paths below are in that crate). They judged the old service and are kept as history:

- `"generation: at most one matchmaker set is authoritative per generation"`, `"generation: a
  reconstruction is the union of the frozen quorum above its maximum watermark"`, `"generation: a
  frozen generation never thaws"` (`audit/matchmaker.rs`).
- `"generation: a chosen set was voted by a majority of its old generation at one ballot"`,
  `"generation: a matchmaker-set handover completes"`, `"generation: a node finishes a handover
  whose reconfigurer died"` (`audit/matchmaking.rs`).
- Driver sites (`paros-roles/src/node/draws.rs`, `shared.rs`): abandon a handover while stopping,
  bootstrapping or deciding; `"generation: a freeze closes on its first quorum"`; `"generation: the driver skips a
  due handover re-send"`.

**Divergences from the sources:**

- [MMP §5] persists the successor in a name service such as DNS. paros keeps the link at the
  frozen matchmakers, and a node learns a set only from its matchmaker pool.
- The handover's decree is also what `cell init` uses to choose its plan (#277).
- [MMP §5] does not say how a reconfigurer that restarts picks its next ballot. paros keeps the
  decree round on the node's disk (#1229).
- [MMP §5] lets a new node learn the current set from the name service. In paros every
  incarnation of a journal starts at its bootstrap set and walks the successor links forward.
- [MMP §5] has the proposer that chose `M_new` drive the handover. paros lets any node finish a
  stalled one; the `Stop` carries the target, so the finish proposes the same set.

## 10. Pitfalls

- **Decree ballot reuse.** A fresh reconfigurer reused a ballot its earlier incarnation may have
  had a value accepted at: two values at one ballot (the handover model checker, seed 103). The
  floor of the stop quorum does not prevent it alone: a `Stopped` sent to the earlier incarnation
  can complete the stop quorum of the later one (#1229 (a stale `Stopped` reply reuses a decree
  ballot), `specs/tla/decree-restart/`). The reconfigurer writes its decree round to
  disk before the round's first request leaves (`ReconfigurerReady::round`), the rule of the
  allocator frontier in [persist before send](persist-before-send.md).
- **Publishing a proposal.** A successor published before it was chosen could leave two sets
  acting as `g + 1`. `Chosen` leaves only from `Publishing`.
- **A set chosen half-initialized.** A member that never got the bootstrap would answer with an
  empty registry. The reconfigurer waits for every target member before the decree.

## 11. Relatives

- [Matchmaking and Phase 1 over every configuration](matchmaking.md): what the registries serve.
- [Configuration GC and retirement](configuration-gc.md): the watermark a handover carries.
- [Single-decree Paxos](single-decree-paxos.md): the decree.
- [Reconfiguration as a round change](reconfiguration.md): the acceptors' side.

## 12. Sources

- [MMP] Whittaker et al., *Matchmaker Paxos: A Reconfigurable Consensus Protocol*:
  `docs/references/papers/matchmaker-paxos/transcript.md` §5 (reconfiguring matchmakers), §7.3,
  Appendix B (safety across matchmaker sets).
- frankenpaxos: `docs/references/frankenpaxos/05-matchmaker-reconfiguration.md` §5 (the
  `Reconfigurer`).

[MMP]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §5]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §7.3]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP Appendix B]: ../../references/papers/matchmaker-paxos/transcript.md

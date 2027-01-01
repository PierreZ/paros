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
  only** (`docs/design/consensus-rules.md`).
- Matchmakers crash and restart from their disk. A wiped matchmaker never serves empty: a
  bootstrap member whose store has no format marker boots inactive, and a handover replaces it
  ([boot safety](boot-safety.md), #1670 (wiped matchmaker guard)).
- Any node may drive a handover, and two may run at once with different targets.

## 3. Roles and state

| Role | State | Durable? |
|---|---|---|
| Matchmaker (`generation.rs`) | its generation and phase (active, `Stopped`), a pending bootstrap, its decree acceptor record, the chosen successor once learned, the format marker | yes |
| Reconfigurer (`MatchmakerReconfigurer`), run by the owner (the journal controller) | the run id of this run, the phase (`Idle`, `Stopping`, `Bootstrapping`, `Deciding`, `Publishing`), the stop answers, the reconstruction and its bootstrap, the decree's proposer | no |
| Node | the matchmaker set it believes in force for its journal | learned from the wire |

## 4. Normal flow

1. **Stop.** The reconfigurer sends `Stop { g }` to every member of `M_g`. A `Stop` names no
   target: each owner brings its own. A stopped matchmaker freezes durably: it never registers
   again, and answers its registry, its watermark and its decree promise. The registry comes in
   pages: a `Stop` names a cursor (`from_ballot`), each `Stopped` carries one page and the digest
   of the whole registry, and the reconfigurer asks the next page at once. A member counts for the
   quorum only once its last page rebuilt a registry with that digest (paper departure M17).
2. **Bootstrap.** At the last page of the member that completes a quorum of `M_g` (f + 1 whole answers, [MMP §5]
   `StopB`), it reconstructs: `w` = the maximum watermark, `H` = the union of the histories
   at or above `w`. It sends `Bootstrap { g + 1, target, w, H }` to every member of the target,
   in pages: a new matchmaker keeps the pages in memory, answers the cursor it asks next, and
   writes the bootstrap only once its last page rebuilt the digest (paper departure M17).
   The first write closes at a **majority** of the target; the reconfigurer keeps the bootstrap
   in memory and sends it to the other members until each one serves the set (#1766 (matchmaker
   owner design), rule 6).
3. **Decide.** It runs single-decree Paxos with `M_g` as acceptors (`DecreePrepare`,
   `DecreeAccept`), at a ballot `(round, run id)`: the run id is new at each run of the
   reconfigurer, and the round is above the stop quorum's maximum decree promise. If a competing proposal was already voted, P2c makes it
   propose that one.
   The value of the decree is the whole successor set, `MatchmakerSet` of generation `g + 1`:
   its members and, when the owner named them, the **endpoint** of each member
   (`MatchmakerReconfigurer::start_naming`). A member stores the endpoints with the set it
   activates or freezes, so a task that learns a set learns where its members are: a node
   reaches a matchmaker through the endpoints of the set it believes in force, so a
   matchmaker can join under a new id (#1869 (pool refills)). The core never decides on an
   endpoint.
4. **Publish.** It sends `Chosen { g, successor }` to `M_g ∪ successor`, until a quorum of `M_g`
   learned it and every member of the successor serves it. A successor member activates its pending bootstrap; an old member records the link
   and stays frozen.

```mermaid
sequenceDiagram
    participant R as Reconfigurer
    participant Old as M_g (a quorum)
    participant New as M_g+1 (a majority first)
    R->>Old: Stop
    Old->>R: Stopped(page of the registry, digest, w, decree promise)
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

- **The reconfigurer dies.** It holds no durable state. A later run, with a new run id, by this
  owner or another, re-runs the steps: `Stop` is idempotent, the bootstrap is keyed by the proposed set, and the
  decree's votes are durable at `M_g`. The retry adopts what was chosen or completes what was
  started.
- **An owner meets a frozen generation.** A member that reports itself stopped with no
  successor means a handover stalled mid-way. The owner (item M1 of `paros-controller`)
  finishes it toward its own target: a member that holds the set stays, a stuck one gives its
  place to a spare, or stays when no spare runs. If a vote was already cast, P2c makes the
  decree choose that set. A node does not finish it: a leader that meets it in a refused GC ack
  (`GcStep::Frozen`) waits.
- **A member that does not serve the set.** It missed the bootstrap and its owner died. The
  owner replaces it with a spare, or, with no spare, hands the set over to itself, which gives
  it the bootstrap of the next generation (item M2, [`specs/tla/handover-heal/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover-heal/), control
  `noself`).
- **A chosen set that no majority serves.** Its owner died, and members that held the bootstrap
  lost their stores, so fewer than a majority can serve it. The owner runs the handover of the set
  before toward the chosen set (item M1b), also when each frozen member recorded the chosen set. A
  refusal that names the chosen set turns the run to it, and the reconstruction of a frozen majority
  of the set before is its bootstrap, since any frozen majority gives a valid one (#1841 (a later
  owner cannot bootstrap a chosen set again),
  [`specs/tla/handover-rebuild/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover-rebuild/),
  control `norebuild`). When a member, old or new, already serves the chosen set and too few frozen
  members of the set before are left, that stop can never close: the owner then tells the chosen set
  to its other members, and each one that holds the bootstrap serves it
  (`Controller::tell_served_set`).
- **A straggler.** A member that never heard `Chosen` is told again by the owner: the journal
  controller sees it in the feedback of the matchmakers (item M3 of `paros-controller`), and a
  node that believes an older set is told the same way. A node relays nothing.
- **A stalled handover.** A member that is only slow is waited for, with no limit. The owner
  abandons the handover (`abandon`) when only members that are dead, or that lost their store, can
  end its step, or when a matchmaker reports a later set. The owner that meets the frozen set
  finishes it.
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
  run; each run carries a new run id in its ballots ([`specs/tla/decree-restart/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/decree-restart/), `run`).
- **The facts survive.** The registrations above the watermark, the watermark and the retired
  nodes are carried into every successor generation ([configuration GC](configuration-gc.md)).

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
| The owner | `paros-journal/src/task/controller/handover.rs`: the journal controller runs each handover; `paros-controller` items M1 to M5 (with M1b) decide when |

**Judges today:**

- The models [`specs/tla/handover/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover/) (the owner design: no target in a `Stop`, the close at
  f + 1, the first write at a majority, two owners, a reboot, a lost store),
  [`specs/tla/handover-heal/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover-heal/) (the owner's heal rules), [`specs/tla/handover-chain/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover-chain/),
  [`specs/tla/handover-gc/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover-gc/), [`specs/tla/decree-restart/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/decree-restart/) (the run id across a restart) and [`specs/tla/generations/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/generations/), which traces the walks
  (`HandoverTrace.tla`).
- `consensus-sim`'s flavor `Flavor::handover` and `Action::Handover` (`cluster/handover.rs`),
  with the sites "cluster: a handover chose a new matchmaker set" and "cluster: a wiped bootstrap
  matchmaker booted inactive". `Mutant::ShrinkBootstrap` is refused by the trace check.
- A matchmaker serves one journal (#1430 (tenant catalog in the cell)). A `Stopped` answer
  carries one page of its registry and a `Bootstrap` one page of the rebuilt one, each with a
  cursor and the digest of the whole registry (#1873 (page the handover registry), departure
  M17).

**Divergences from the sources:**

- [MMP §5] lets a new node learn the current set from the name service. In paros every
  incarnation of a journal starts at its bootstrap set and walks the successor links forward.

The departures from Matchmaker Paxos that this card touches are entries of
[`paper-departures.md`](../../design/paper-departures.md): M2 (retirement records cross a handover
as a meet) and M7 (one owner runs each handover, with a run id in its decree ballots; the first
write closes at a majority; the frozen matchmakers keep the link to the successor, and no name
service keeps it).

## 10. Pitfalls

- **Decree ballot reuse.** A fresh reconfigurer reused a ballot its earlier incarnation may have
  had a value accepted at: two values at one ballot (the handover model checker, seed 103). The
  floor of the stop quorum does not prevent it alone: a `Stopped` sent to the earlier incarnation
  can complete the stop quorum of the later one (#1229 (a stale `Stopped` reply reuses a decree
  ballot), [`specs/tla/decree-restart/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/decree-restart/)). Each run of the reconfigurer puts a new run id in its
  decree ballots, so no ballot of an earlier run is one of this run.
- **Publishing a proposal.** A successor published before it was chosen could leave two sets
  acting as `g + 1`. `Chosen` leaves only from `Publishing`.
- **A set chosen half-initialized.** A member that never got the bootstrap would answer with an
  empty registry. It never serves until it holds the bootstrap: a `Chosen` alone does not
  activate it, and a store with no identity mark refuses every bootstrap. The decree waits for a
  majority, which holds the state.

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

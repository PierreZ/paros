# Consensus overview

How the roles of `paros-consensus` fit. Two papers, one for each concern, both in
`docs/references/papers/`: **Compartmentalized Paxos** (Whittaker et al.) splits the work of
the leader into roles that scale on their own; **Matchmaker Paxos** (Whittaker et al.) lets the
acceptor set change without a stop. paros runs both for each journal, and the rules of the
journal (the leader uuid, `expected_seq`, `first_seq`) are judged at apply.
`consensus-rules.md` holds the detailed rules of matchmaking, GC and retirement.

## The roles

| Role | In paros |
|---|---|
| Leader (proposer) | `Proposer` inside `ColocatedNode` |
| Proxy leader | `ProxyLeader` |
| Acceptor, grid quorums | `Acceptor`; `QuorumSystem::Majority` or `QuorumSystem::Grid` |
| Replica | `ReplicaNode` |
| Batcher and unbatcher | `Batcher`, `Unbatcher` |
| Matchmaker | `Matchmaker`; one set for each journal; `MatchmakerReconfigurer` runs a handover |

## The paths

**The write path.** The leader only *sequences*: it gives each command a slot and hands it off.
A proxy leader does the Phase-2 work for that slot, so the leader's CPU and network stop being the
bottleneck. Acceptors may form the grid of SRSM §3.2, so a Phase-2 quorum is one column and not
a majority of all.
Replicas learn chosen slots, walk the contiguous prefix and apply them; that apply is where the
journal state machine judges each `Write`, `Truncate` and `SetLeader` of a slot's batch alone,
through a client table that runs each client request once. The replica `slot % replicas`
answers the clients of a slot, and every replica answers a copy that a client sent again. Batchers group many clients' requests into one slot, and
unbatchers fan the replica's results back out to the clients.

```
 clients ──► batchers ──► LEADER ──────► proxy leaders ──► acceptors (grid)
   ▲         (opt-in)    (Proposer:      (Phase 2a for      ┌────┬────┬────┐
   │                      slot = next)    one slot)         │ a1 │ a2 │ a3 │  Phase 2 quorum
   │                                         ▲              ├────┼────┼────┤  = one column
   │                                         │ 2b acks      │ a4 │ a5 │ a6 │  Phase 1 quorum
   │                                         └──────────────└────┴────┴────┘  = one row
   │                                         │ chosen(slot)
   │                                         ▼
   └──── unbatchers ◄──── replicas: walk the chosen prefix, apply in slot order
          (opt-in)        (journal state machine: leader uuid, expected_seq, first_seq,
                           client table; replica slot % n answers, a copy: every replica)
```

**A stalled slot gets a new round.** No role sends an `Accept` again (#1787 (grid and recover)): the proxy leader has no timer either (#1788 (C2 proxy leaders)).
A lost `Accept` or `Accepted` heals by a new round: the leader's own election clock, or a
learner's `Recover` (frankenpaxos), one election timeout later (`node/recover.rs`). At round `n`,
slot `s` goes to the pair `s + n`: proxy `(s + n) mod p` and column `((s + n) / p) mod cols`, so in
`p * cols` rounds a slot meets every pair ([`specs/tla/grid-recover/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/grid-recover/)). A slot of a proxy leader
that is behind goes to another one, in half of the rounds (`node/proxies.rs`). The new round's Phase 1
meets every column, so it finds the value or proves that none was chosen. On plain Multi-Paxos a
lost `Accept` costs a campaign; frankenpaxos's plain MultiPaxos keeps a re-send timer, the core
does not.

**The read path.** A read never touches the leader (Compartmentalized Paxos §3.4, paros's
`QuorumRead`). The server holding the journal's replica state asks one Phase-1 quorum (a row) for
the highest slot each acceptor has voted in. Any chosen slot was voted by some acceptor in every
row, so the maximum covers everything chosen. The server waits until its applied prefix reaches
that maximum, then answers.

```
 client ──Read──► replica ──"highest vote?"──► one row of acceptors
                     │    ◄── max watermark w ──┘
                     │  wait until applied prefix ≥ w
 client ◄──records───┘
```

## The matchmaker set handover

One owner runs each handover (#1766 (matchmaker failure: one owner)).
The handover is the one of the Matchmaker Paxos paper (MMP §5), as `matchmaker/reconfigurer.rs`
builds it, run by one owner, the journal controller, as the `Reconfigurer` role of frankenpaxos:

- **Each owner brings its target.** A `Stop` names no target. An answer to a freeze proves only
  that the old set stopped; it never chooses the members. An owner that meets a stopped set
  with no successor finishes it toward its own target: a member that holds the set stays, a
  stuck one gives its place to a spare, or stays when no spare runs. The decree chooses one set
  (P2c), whatever the owners propose. A node never starts or finishes a handover by itself.
- **The stop closes at f + 1 answers.** The reconfigurer builds the successor state at the
  `Stopped` that completes a majority of the old set (MMP §5, `StopB`): the maximum GC floor,
  the union of the registrations at or above it and the retired nodes that every report of the
  stop quorum holds. No driver step is needed for the close.
- **The first write to a new set needs a majority.** The decree opens once a majority of the
  target holds the bootstrap. The owner keeps the bootstrap in memory and sends it to the other
  members until each one serves the set. So a stopped set can always finish, toward itself
  too.
- **The owner keeps nothing on disk.** Each run draws a new run id, and its decree ballots
  carry it, so a stale `Stopped` of an earlier run never shares a ballot with a later run
  (#1229).
- **A lost store never runs again under its id.** Every matchmaker store, spares included,
  holds an identity mark from its creation (`MatchmakerHardState::formatted`), and a store
  with no mark refuses every bootstrap (#1670 (wiped matchmaker guard)): an empty member that
  served would drop registrations and the floor from a quorum. It comes back only as a new
  spare id.

The model [`specs/tla/handover/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover/) checks these rules: the journal controller owns the
set and runs the handover, a `Stop` names no target, the
first write needs a majority of the new set, the owner keeps nothing on disk, and a lost store
never runs again under its id. `FloorCarried`, `RegistrationCarried` and `ChosenOnce` hold with
two owners, an owner reboot and lost stores. The controls fail: a lost store that boots again
under its id (`lost_reboot`), and a frozen member that serves (`frozen_serves`). The checks show
that the first write must be at a majority. The write to every member is safe too. But with no
spare left, a set then stays stopped for ever once a member of the target is lost
(`live_every`).

The size of a set is a rule of the caller, above the core:

- A set has a durable size, `2F+1`, and a failure never changes it. The size is the recorded
  number of members; a member that is gone does not change it.
- A change that cannot fill the size waits and reports a typed reason.
- Only a resize record changes the size.
- **A resize waits for the handover.** The
  operator records a new size only while no handover target is named. The decree of a handover
  runs over the old matchmakers, which do not read the control journal, so a size recorded after
  the target is named would be lost: the handover would choose a set of the old size. The core
  does not check this rule: it proposes the target that the caller named (`known-limits.md`, L17).

**Matchmaker sets are generations** (#563): every matchmaking message is fenced by generation,
and so is each order of the owner to the matchmakers; matchmaker quorums are
**majorities only**; the handover's decree is the shared `Proposer` + `Acceptor` over a one-slot
log (no second Paxos kernel). The owner that runs the handover keeps nothing on disk: each run
draws a new run id, and its decree ballots carry it. A `Stopped` reply carries no incarnation, so a reply sent to an
earlier run can reach a later one, and the floor of the stop quorum alone does not keep the
ballots apart; the run id does ([`specs/tla/decree-restart/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/decree-restart/), `run`). The decree still opens above
that floor, which skips rounds that the matchmakers would refuse. A set holds the state of one journal, and one `Matchmaker` serves one journal: a `Stopped` answer carries one page of the
registry of its member, and a `Bootstrap` one page of the rebuilt registry, each page with a cursor and the digest of the
whole registry (departure M16 of `docs/design/paper-departures.md`).

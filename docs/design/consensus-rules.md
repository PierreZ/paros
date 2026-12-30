# Consensus rules

The protocol rules of `paros-consensus` that span many modules: matchmaking, reconfiguration,
GC, retirement and the matchmaker set generations, then the invariants of the journal that the
log carries. Each rule describes the code on `main`. The module docs hold the detail. A model named `specs/tla/<folder>/` is a hand model at commit
`301b57d`. A PR that changes one of
these rules updates this page.

## Matchmaking, reconfiguration, GC, generations

- **Matchmaking, then Phase 1.** A candidate registers `(b, C_b)` at a matchmaker quorum before
  any `Prepare`; histories are unioned above the **maximum** watermark into `H_b`. Phase 1 needs
  a promise quorum of **every** configuration in `H_b` — never `quorum(union)` — and Phase 2
  addresses `C_b` alone. A refusal counts as no answer (MMP §3.2, f + 1 `MatchB`; #1677 (wait
  for f + 1 MatchB)): the campaign ends only once the matchmakers that did not refuse cannot make
  a quorum, or at once when the refusal names a later matchmaker set. A
  refusal raises the round floor at once. A slow campaign is re-asked on election timeouts, never abandoned by the clock.
- **The matchmakers decide no configuration.** A registration is a belief (an ordinary
  campaign, which registers the stored configuration) or a reconfiguration (a leader's move).
  Both are records that every later Phase 1 covers until a GC floor rises above them. No record
  tells a node which configuration to campaign with: any configuration is safe, since Phase 1
  covers every configuration of `H_b` (MMP §3.3), and the configuration of a campaign comes
  from outside (MMP §4.2).
- **The stored configuration** (#1777 (campaign with the stored configuration), MMP §4.2: the
  configuration of a campaign comes from outside). A node stores the last configuration it
  heard or that the operator ordered (`WriteOp::StoredConfig`, `Storage::stored_config`,
  `ColocatedNode::order_configuration`), and a boot campaigns with it: no probe, and its
  members join the pool again. Any node of the pool campaigns with its stored configuration,
  a member or not; a node outside it waits two election timeouts, so a member wins first, and
  a `Prepare` of its campaign does not restart a member's election clock (only a member of the
  campaign configuration that the `Prepare` carries does), so several
  such nodes in turn cannot keep every member from campaigning. A
  node whose retirement was checked never campaigns. An order is bound to no ballot until a
  campaign or a move registers it, and the next configuration the node hears (a beat) replaces it, as does the configuration a
  matchmaker quorum names when it refuses the order for a retired node, so the owner sends it
  again until it is in force. An order that no matchmaker quorum can take is refused (#1692). A node that
  stores no configuration campaigns with the bootstrap configuration, with no probe first
  (#1779 (remove the membership probe)). Decision: `journal-controller.md`, "Who chooses the
  acceptor configuration".
- **No membership probe** (#1779 (remove the membership probe), MMP §4.2): a node never asks
  the matchmakers which configuration is in force; the only matchmaker round trip that is not
  a campaign is the retirement check. A campaign's re-ask on an election timeout also asks the
  matchmaker pool outside the believed set; an outsider's answer counts only as a `Generation`
  refusal that names a later set (#858 (boot from the cached registry)), and such a refusal
  abandons the campaign. A retirement check opens on a tag of its own (the next campaign
  round, under the round floor), and a node whose check is open never campaigns: its election
  clock asks the check again, the members that did not agree and every other matchmaker of the
  pool. A member that never installs (`Inactive` for good) holds the check, and only a
  matchmaker that a handover moved on can name the set in force. A refusal at the check's tag
  that names a later set moves the belief; the check of the old set ends, and the node asks
  the new set the same floor at once, on a fresh tag (a set that moves faster than the
  operator comes back ended every check otherwise). An outsider counts only by a `Generation`
  refusal (#1734 (retire check stalls on an inactive matchmaker)).
- **A reconfiguration is a round change** (`ColocatedNode::reconfigure`): a configuration is bound
  to a ballot and never edited. A settled leader moves to the next step of its ballot with
  `C_new` and runs no Phase 1 on it (MMP §3.6, §4.4); it seals each old configuration with a
  fence `Prepare` and decides nothing at the step before the fence holds, so that a quorum read
  on an old configuration sees the move ([`specs/tla/zero-stall/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/zero-stall/)). A leader that may not move
  re-campaigns with `C_new`. **Removed is not shut
  down**: a removed node keeps answering Phase 1 for ballots it took part in (acceptor guards are
  pool-based, never configuration-based).
- **GC**: a configuration is forgotten only once no future leader can need its Phase-1 quorum. A
  floor is **effective only once a matchmaker quorum acked it durably** (`GcStep::Effective`);
  only then are acceptors retirable. Only an applied ack counts (MMP §3.4, f + 1 `GarbageB`): a
  refusal counts for nothing, whatever floor it reports, because a majority of the refuser's
  later generation can still hold a lower floor ([`specs/tla/handover-gc/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover-gc/), #1666 (count only
  applied acks)). A refusal that names a later set teaches it, and the tally starts over there.
  A candidate that hears two floors passes the highest one on to the matchmakers below it
  (departure M13). The leader keeps sending the request after the floor is effective, until every matchmaker of
  the set in force acked it (frankenpaxos; #1853 (stale registrations)).
  The GC request waits for a Phase-2 quorum of `C_b` whose acceptor floor is above the election
  fence `F`, so that each later Phase 1 is sent to the learners, and for `f + 1` learners of
  `C_b` that reported every slot up to `F`, because the learners of an old configuration retire
  with it (MMP §3.5 scenario 3, #1781, #1962 (GC lets the last copies go)). A learn writes no vote and raises no promise; a slot learned chosen above a campaign's or
  a leader's ballot ends it.
- **Retire carries the evidence**: the operator sends the effective watermark and
  `ColocatedNode::may_retire` checks six legs (matchmakers, not a member, not the leader,
  watermark above `last_member_ballot`, belief bound to exactly that watermark, the
  matchmakers' check of the registrations that name the node). The fence
  `last_member_ballot` also covers every campaign the node opened with a configuration naming
  it: the registration stays in the matchmakers' histories whether or not the campaign went on. A leader's beat carries the floor it made effective
  (`Heartbeat::gc_floor`), and a node whose slot was **released** without a `Retire` keeps
  answering the journal until `may_retire` holds on a floor it heard
  (`ColocatedNode::may_retire_heard`): a released slot is not a retirement. The node reports
  that floor to the journal controller while the matchmakers have not checked it
  (`NodeFeedback::retirement_unchecked`), and rule 6 of `paros-controller` orders its `Retire`
  on it. The heard floor is a floor that a leader made effective, so the retirement on it is
  the `Shutdown` step of [`specs/tla/node/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/), which needs an effective floor (#1667 (the lingering
  released node)). The fence is durable and covers registrations of other nodes too (#1002 (retire fence gaps)): the registration fence is a node scalar
  (`WriteOp::RegistrationFence`, read back at boot), and a sixth leg needs every matchmaker
  of the set in force to have agreed, under the node's belief, that no registration at or above
  the floor names it (a `Retire` request whose answers carry `named` and echo the check's
  floor in `retiring`, so a late answer at a tag that a restart drew again is no agreement,
  #1686 (stale probe answer); `check_retirement`, a
  `Retire` refused `unchecked` until then). Each matchmaker that agrees records the node as
  retired, durably, before it answers, and refuses every later registration naming it
  (`MatchRefusal::Retired`); a handover carries the records that every frozen member of its
  stop quorum holds, so a completed retirement crosses it and the record of a check that did
  not complete stays behind ([`specs/tla/handover-scalars/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover-scalars/), `named`).
  A candidate drops from `H_b` a configuration that only abandoned ballots registered
  (PR #1064 (gone-node gap)): every registration naming it lies strictly
  between the watermark and the ballot, and each ballot's owner promised the candidate with an
  owner testimony (`Promise::won`, the highest ballot it won Phase 1 at, durable as
  `WriteOp::Phase2Opened` before its first `Accept`) below it: a ballot that never won holds no
  vote, a stale campaign that prepared and lost included ([`specs/tla/abandoned-ballot/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/abandoned-ballot/)). The
  candidate sends its `Prepare` to each such owner too, since an owner is often outside every
  configuration of `H_b`, and a promise that only testifies can complete the win.
  A history page keeps each owner's lowest registration of each configuration, so the
  candidate sees every owner.
  **A retirement is final**: a node that retired, or that a matchmaker holds retired
  (`MatchmakerFeedback::retired`), is never booked again, so placement gives a machine that
  comes back a new id. A node that left and did not retire is a spare again, whether it voted or
  not: its store keeps its promises and its votes, and the papers reuse an acceptor across
  configurations (departure M3; the quiet tail of journal-sim books each such node to prove that
  it is a usable spare; [`specs/tla/retire-spare/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/retire-spare/) checks the rule, `Spare = "unvoted"`, which has
  no votes, with the control `spare_again_no_tomb` of `retire-fence`)
  (`journal-controller.md`, "What a controller and a node remember"). A check writes a durable `RetireMark { checked }`, and a boot that
  reads it stays checked and asks no matchmaker to take it back; a checked node never
  campaigns (#1777 (campaign with the stored configuration)). [`specs/tla/retire-fence/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/retire-fence/) with
  `Rebook = FALSE` checks that no reconfiguration then names a node that a matchmaker holds
  retired (`NoTombNamed`), and `rebook_refused` is the control. A stale belief can still name
  a retired node; each matchmaker's `Retired` refusal counts as no answer (#1677), and the
  campaign ends once no quorum can take it. The plain path writes and sends nothing new. The operator's half: retire no node a
  reconfiguration it asked for above the floor names, and ask no retirement check of one
  either (rule 6 of `paros-controller`). Two controllers can still do it: a check that fails
  at the one matchmaker that took a reconfiguration naming the node leaves the others holding
  it retired, while that matchmaker reports the reconfiguration as effective. So a node records
  which matchmaker holds which node retired, from each `Retired` refusal of the generation in force
  (`RetiredHeard`). It forgets them when it learns a later set, because a handover drops the record
  of a check that did not complete (M2 of `paper-departures.md`). A
  campaign on a configuration that those matchmakers leave with no quorum ends on their
  refusals, and the node picks no other configuration itself. With no leader, or while rule 2
  holds on `LeadershipMoves`, the owner gives
  such a node a registration that a matchmaker keeps (`ColocatedNode::adopt_registered`, rule
  1b of `paros-controller`; `paper-departures.md`, M1). An **order** is a new configuration of the owner, bound to no ballot; an
  **adoption** points a node to a registration that the matchmakers keep, bound to its ballot,
  so the matchmakers judge it by M4 as any belief; a leader refuses a
  reconfiguration onto such a configuration (`ReconfigureRefusal::Retired`), and a node refuses
  such an order. One refusal proves nothing: the others may still take the configuration
  (#1692 (no leader after a check of a named node), `retire-takeover/`).
- **Matchmaker sets are generations**: every matchmaking message is fenced by generation, the
  coordinator's `ReconfigureMatchmakers` too (#563: the node refuses an ask whose generation is
  no longer in force, so a re-ask the read left stale never starts a second handover);
  matchmaker quorums are **majorities only**; the handover's decree is the shared `Proposer` +
  `Acceptor` over a one-slot log (no second Paxos kernel). **One owner runs each handover**
  (#1766 (matchmaker owner design), [`specs/tla/handover/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover/),
  [`specs/tla/handover-heal/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover-heal/)): the journal controller, as the `Reconfigurer` role of
  frankenpaxos; a node never starts or finishes a handover by itself, and a GC `Frozen` answer
  only waits. The owner keeps nothing on disk: each run of a `MatchmakerReconfigurer` draws a new
  run id, and its decree ballots carry it (`Ballot { round, node: NodeId(run), step: 0 }`), so a
  `Stopped` sent to an earlier run that reaches a later one (#1229 (a stale `Stopped` reply
  reuses a decree ballot)) is never of its ballot; the decree opens above the stop quorum's
  maximum decree promise, which only skips rounds the matchmakers refuse. A `Stop` names no
  target: each owner brings its own, and an owner that meets a stopped set finishes it toward
  its own target (a member that holds the set stays, a stuck one gives its place to a spare, or
  stays when no spare runs). A `Stopped` answer is one page of the frozen registry: the `Stop`
  names a cursor, each page carries the digest of the whole registry, and a member counts only
  once its last page rebuilt a registry with that digest (M17 of `paper-departures.md`). The stop
  closes at the member that completes a majority (MMP §5). The bootstrap travels in pages too: a
  new matchmaker keeps them in memory, answers the cursor it asks next, and writes the bootstrap
  only once its last page rebuilt the digest (M17). The first write closes at a majority of the target, and the owner keeps the bootstrap in
  memory and sends it to the other members until each one serves the set (a departure from
  the write to every member of frankenpaxos: with it, a stopped set whose target lost a member
  never finishes; `live_every` of `handover/`). Every matchmaker store, spares included,
  holds the identity mark from its creation (`MatchmakerHardState::formatted`), and a store
  with no mark refuses every bootstrap, so a lost store never serves under its id again at
  any generation (#1670 (wiped matchmaker guard); it closed L28). `MatchmakerSet::new` / `AcceptorConfig::new` and their fallible `try_*` forms (for wire
  and operator input) are the only constructors.

Depth: module docs of `matchmaking.rs`, `node/matchmaking.rs`, `node/reconfigure.rs`,
`node/gc.rs` (`may_retire`), `matchmaker.rs`, `matchmaker/reconfigurer.rs`,
`models/handover.rs`; the cards [matchmaking](../knowledge/concepts/matchmaking.md),
[matchmaker generations](../knowledge/concepts/matchmaker-generations.md) and
[configuration GC](../knowledge/concepts/configuration-gc.md).

## Protocol invariants

- **Truncation is a Paxos-decided control command** (`Truncate`, proposed by the leader), **fenced
  by the leader uuid like a `Write`** (#228, #241): judged at apply, a stale or foreign caller is
  refused in place; an accepted one raises `first_seq` and every node compacts lazily when its
  walk reaches the slot. paros runs no application and takes no snapshot; record bytes are
  opaque.
- **The leader uuid is the writer fence** (#241): `SetLeader(new, old)` is a compare-and-set,
  `Write` and `Truncate` carry the uuid, and the core's term counter never reaches a data-plane
  reply (a client sees `JournalView`; an operator's `Inspect` shows the term). The journal trusts its clients to draw fresh uuids: a reinstated uuid wins.
- **A trim-point jump** (`Message::TrimmedTo`) recovers a below-floor node: it carries a floor
  and the journal state, no bytes and **no ballot**; the promise never moves. On a matchmaker
  deployment, a leader or candidate that jumps past its chosen prefix and past its acceptor floor
  becomes a follower (`end_past_floor`); a member campaigns again after two ticks with no leader
  (`SOON_TICKS`), unless a beat stops its clock first.
- **One ballot, one leader**: only the node that a ballot names leads at it, so a leader moves
  only by an election.
- **Election gap fill**: a new leader re-proposes every reported slot *and* fills every
  unreported slot below its frontier with a `Noop`, because pipelining can strand a slot no one
  would ever propose again, freezing the chosen prefix for every node. The fill and the allocator
  start at the higher of the acceptor floor (the floor point) and the floor of the leader's own
  replica (`ColocatedNode::settled_floor`), not at the leader's chosen prefix: the slots below it
  are chosen, and the leader's replica folded them or `f + 1` learners hold them. A slot above it
  is recovered from the votes of the promise quorum even when the leader's own replica learned it
  (P2c gives the chosen command).
- **The acceptor floor follows the floor point** (Compartmentalized Paxos §3.3): each learner
  reports a watermark that an fsync covers (`WriteOp::Report`), the leader takes the `f + 1`-th
  highest report (`AcceptorConfig::floor_point`) and carries it on its beats, and an acceptor drops
  its votes below it. Reports and floors rise on one beat of `Limits::report_beats`, or sooner for a
  page of slots, a full memory or a GC that waits (`Limits::mark`). On a matchmaker deployment the floor point stops at the leader's own chosen
  prefix. Nothing else raises an acceptor floor: a compaction or a trim-point jump
  moves the floor of one learner, and one learner is not `f + 1`. Phase 1 asks from the acceptor
  floor; the learners serve the slots below it.
  A `Nack` carries the sender's acceptor floor, and the receiver raises its own to it: a candidate
  whose floor lags asks again from a higher point (`AskAgain` of [`specs/tla/replica-watermark/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/replica-watermark/)).
- **A campaign that could not win opens again soon** (`NextCampaign`, liveness only): its `Prepare`
  asked from below a floor, or its `MatchA` met a handover of the matchmakers. The node
  campaigns after two ticks with no leader, not after its election timeout, once it knows the
  floor or the new set. One new floor or one new set gives one such campaign. A new set whose
  members do not serve it yet ends that campaign, and the next one waits the election timeout.
- **The allocator frontier is durable by construction**: a leader records every round it opens
  (`record_own_round`).

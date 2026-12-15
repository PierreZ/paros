# Consensus rules

The protocol rules of `paros-consensus` that span many modules: matchmaking, reconfiguration,
GC, retirement and the matchmaker set generations, then the invariants of the journal that the
log carries. Each rule describes the code on `main`. The module docs hold the detail, and the
TLA+ models in `specs/tla/` check the rules (`specs/tla/README.md`). A PR that changes one of
these rules updates this page.

## Matchmaking, reconfiguration, GC, generations

- **Matchmaking, then Phase 1.** A candidate registers `(b, C_b)` at a matchmaker quorum before
  any `Prepare`; histories are unioned above the **maximum** watermark into `H_b`. Phase 1 needs
  a promise quorum of **every** configuration in `H_b` — never `quorum(union)` — and Phase 2
  addresses `C_b` alone. A refusal counts as no answer (MMP §3.2, f + 1 `MatchB`; #1677 (wait
  for f + 1 MatchB)): the campaign ends only once the matchmakers that did not refuse cannot make
  a quorum, or at once when the refusal names a later matchmaker set. A membership probe counts
  a refusal the same way, so a member that lags behind the set never holds a probe back. A
  refusal raises the round floor at once. A slow campaign is re-asked on election timeouts, never abandoned by the clock.
- **A belief is not a fact.** A registration is a belief (an ordinary campaign) or a
  reconfiguration; the **effective configuration** is the highest-ballot reconfiguration the
  matchmakers report: a candidate takes the maximum over the answers it heard, and a handover's
  `close_stop` the maximum over its stop quorum, so a reconfiguration that only a minority
  holds can become effective. A campaign whose histories name another abandons, adopts it and re-campaigns
  (`MatchStep::StaleConfiguration`), unless it sits at or below a leadership the node knows won
  (the probe floor, #278: a minority held it); beliefs never trigger that.
- **The stored configuration** (#1777 (campaign with the stored configuration), MMP §4.2: the
  configuration of a campaign comes from outside). A node stores the last configuration it
  heard or that the operator ordered (`WriteOp::StoredConfig`, `Storage::stored_config`,
  `ColocatedNode::order_configuration`), and a boot campaigns with it: no probe, and its
  members join the pool again. Any node of the pool campaigns with its stored configuration,
  a member or not; a node outside it waits two election timeouts, so a member wins first. A
  node whose retirement was checked never campaigns. An order is bound to no ballot, and the
  next configuration the node hears (a beat, a probe) replaces it, so the owner sends it again
  until it is in force. An order that no matchmaker quorum can take is probed again and falls
  back (#1692). Decision: `docs/architecture/04-8-journal-controller.md`, "Who chooses the
  acceptor configuration".
- **Membership probe** (`MembershipProbe`): an incarnation with no stored configuration boots
  believing the bootstrap configuration and asks a matchmaker quorum for the effective one,
  registering nothing, before its first campaign. A node only registers a belief it heard
  or stored. A probe adopts a
  reconfiguration only above what the node knows is in force, the fact its belief matches or
  a leadership it knows won, never a campaign it only promised; a probe that closed with its
  node outside still folds its late answers (#278). A re-ask also asks the matchmaker pool
  outside the believed set; an outsider's answer counts only as a `Generation` refusal that
  names a later set (#858 (boot from the cached registry)). A campaign's re-ask on an election
  timeout does the same, and such a refusal abandons the campaign: a node that heard a belief
  naming it skips the probe and campaigns on its boot-time set, which may be gone for good.
  A retirement check's re-ask under a followed leader asks the members that did not agree and
  every other matchmaker of the pool: a member that never installs (`Inactive` for good) holds
  the check, and only a matchmaker that a handover moved on can name the set in force. A refusal
  at the check's tag that names a later set moves the belief and ends the check; an outsider
  counts only by a `Generation` refusal (#1734 (retire check stalls on an inactive matchmaker)).
- **A reconfiguration is a round change** (`ColocatedNode::reconfigure`): a configuration is bound
  to a ballot and never edited; the leader re-campaigns with `C_new`. **Removed is not shut
  down**: a removed node keeps answering Phase 1 for ballots it took part in (acceptor guards are
  pool-based, never configuration-based).
- **GC**: a configuration is forgotten only once no future leader can need its Phase-1 quorum. A
  floor is **effective only once a matchmaker quorum acked it durably** (`GcStep::Effective`);
  only then are acceptors retirable. Only an applied ack counts (MMP §3.4, f + 1 `GarbageB`): a
  refusal counts for nothing, whatever floor it reports, because a majority of the refuser's
  later generation can still hold a lower floor (`specs/tla/handover-gc/`, #1666 (count only
  applied acks)). A refusal that names a later set teaches it, and the tally starts over there.
  The compaction floor and the GC watermark never wait on
  each other.
- **Retire carries the evidence**: the operator sends the effective watermark and
  `ColocatedNode::may_retire` checks six legs (matchmakers, not a member, not the leader,
  watermark above `last_member_ballot`, belief bound to exactly that watermark, the
  matchmakers' check of the registrations that name the node). The fence
  `last_member_ballot` also covers every campaign the node opened with a configuration naming
  it: the registration stays in the matchmakers' histories whether or not the campaign went on
 . A leader's beat carries the floor it made effective
  (`Heartbeat::gc_floor`), and a node whose slot was **released** without a `Retire` keeps
  answering the journal until `may_retire` holds on a floor it heard
  (`ColocatedNode::may_retire_heard`): a released slot is not a retirement. The node reports
  that floor to the journal controller while the matchmakers have not checked it
  (`NodeFeedback::retirement_unchecked`), and rule 6 of `paros-controller` orders its `Retire`
  on it. The heard floor is a floor that a leader made effective, so the retirement on it is
  the `Shutdown` step of `specs/tla/node/`, which needs an effective floor (#1667 (the lingering
  released node)). The fence is durable and covers registrations of other nodes too (#1002 (retire fence gaps)): the registration fence is a node scalar
  (`WriteOp::RegistrationFence`, read back at boot), and a sixth leg needs every matchmaker
  of the set in force to have agreed, under the node's belief, that no registration at or above
  the floor names it (a membership probe whose answers carry `named` and echo the check's
  floor in `retiring`, so a plain probe's late answer at a tag that a restart drew again is
  no agreement, #1686 (stale probe answer); `check_retirement`, a
  `Retire` refused `unchecked` until then). Each matchmaker that agrees records the node as
  retired, durably, before it answers, and refuses every later registration naming it
  (`MatchRefusal::Retired`); the record crosses a handover as a union.
  A candidate drops from `H_b` a configuration that only abandoned ballots registered
  (PR #1064 (gone-node gap)): every registration naming it lies strictly
  between the watermark and the ballot, and each ballot's owner promised the candidate with an
  owner testimony (`Promise::won`, the highest ballot it won Phase 1 at, durable as
  `WriteOp::Phase2Opened` before its first `Accept`) below it: a ballot that never won holds no
  vote, a stale campaign that prepared and lost included (`specs/tla/abandoned-ballot/`). The
  candidate sends its `Prepare` to each such owner too, since an owner is often outside every
  configuration of `H_b`, and a promise that only testifies can complete the win.
  A history page keeps each owner's lowest registration of each configuration, so the
  candidate sees every owner.
  **A retirement is final**: a removed node id is never booked again, so placement gives a machine
  that comes back a new id. One exception (#1711): a node that left,
  restarted and knows of no configuration that names it (`NodeFeedback::named` is zero), and
  that no matchmaker holds retired (`MatchmakerFeedback::retired`), is a spare again, as a
  fresh machine is; a party that knows the node was named never books it (the quiet tail of
  journal-sim books it to prove that it is a usable spare, as a party that does not know
  would; `specs/tla/retire-fence/` checks the exception, `Spare = "rule"`, with the control
  `spare_again_no_tomb`)
  (`docs/architecture/04-8-journal-controller.md`, "What a controller and a node remember"). A check writes a durable `RetireMark { checked }`, and a boot that
  reads it stays checked and asks no matchmaker to take it back; a checked node never
  campaigns (#1777 (campaign with the stored configuration)). `specs/tla/retire-fence/` with
  `Rebook = FALSE` checks that no reconfiguration then names a node that a matchmaker holds
  retired (`NoTombNamed`), and `rebook_refused` is the control. A stale belief can still name
  a retired node; each matchmaker's `Retired` refusal counts as no answer (#1677), and the
  campaign ends once no quorum can take it. The plain path writes and sends nothing new. The operator's half: retire no node a
  reconfiguration it asked for above the floor names, and ask no retirement check of one
  either (rule 6 of `paros-controller`). Two controllers can still do it: a check that fails
  at the one matchmaker that took a reconfiguration naming the node leaves the others holding
  it retired, while that matchmaker reports the reconfiguration as effective. So a node records
  which matchmaker holds which node retired, from each `Retired` refusal and from each probe
  answer, which names the retired nodes of the prober's belief, of the effective configuration
  and of the highest registration (`RetiredHeard`, `MatchOutcome::Probed::retired`: a node
  that only probes registers nothing, so only the probe teaches it); it
  never adopts a configuration that those matchmakers leave with no quorum, and a belief that
  no quorum can take is probed again and falls back, never below a leadership it knows won: to
  an effective configuration a probe answer names, else to the won leadership's configuration,
  else (a restarted node knows none) to the highest registration of either kind an answer names
  (`MatchOutcome::Probed::latest`), else to the bootstrap. A leader refuses a reconfiguration
  onto such a configuration (`ReconfigureRefusal::Retired`). One
  refusal proves nothing: the others may still take the configuration (#1692 (no leader after a
  check of a named node), `retire-takeover/`).
- **Matchmaker sets are generations**: every matchmaking message is fenced by generation, the
  coordinator's `ReconfigureMatchmakers` too (#563: the node refuses an ask whose generation is
  no longer in force, so a re-ask the read left stale never starts a second handover);
  matchmaker quorums are **majorities only**; the handover's decree is the shared `Proposer` +
  `Acceptor` over a one-slot log (no second Paxos kernel). **One owner runs each handover**
  (#1766 (matchmaker owner design), `specs/tla/handover/`,
  `specs/tla/handover-heal/`): the journal controller, as the `Reconfigurer` role of
  frankenpaxos; a node never starts or finishes a handover by itself, and a GC `Frozen` answer
  only waits. The owner keeps nothing on disk: each run of a `MatchmakerReconfigurer` draws a new
  run id, and its decree ballots carry it (`Ballot { round, node: NodeId(run) }`), so a
  `Stopped` sent to an earlier run that reaches a later one (#1229 (a stale `Stopped` reply
  reuses a decree ballot)) is never of its ballot; the decree opens above the stop quorum's
  maximum decree promise, which only skips rounds the matchmakers refuse. A `Stop` names no
  target: each owner brings its own, and an owner that meets a stopped set finishes it toward
  its own target (a member that holds the set stays, a stuck one gives its place to a spare, or
  stays when no spare runs). The stop closes at the `Stopped` that completes a majority (MMP
  §5). The first write closes at a majority of the target, and the owner keeps the bootstrap in
  memory and sends it to the other members until each one serves the set (a departure from
  the write to every member of frankenpaxos: with it, a stopped set whose target lost a member
  never finishes; `live_every` of `handover/`). Every matchmaker store, spares included,
  holds the identity mark from its creation (`MatchmakerHardState::formatted`), and a store
  with no mark refuses every bootstrap, so a lost store never serves under its id again at
  any generation (#1670 (wiped matchmaker guard); it closed L28). `MatchmakerSet::new` / `AcceptorConfig::new` and their fallible `try_*` forms (for wire
  and operator input) are the only constructors.

Depth: module docs of `matchmaking.rs`, `node/matchmaking.rs`, `node/reconfigure.rs`,
`node/gc.rs` (`may_retire`), `matchmaker.rs`, `matchmaker/reconfigurer.rs`,
`models/handover.rs`; `docs/analysis/consensus/matchmaker-gc-and-generations.md` and
`matchmaker-interaction-verification.md`.

## Protocol invariants

- **Truncation is a Paxos-decided control command** (`Truncate`, proposed by the leader), **fenced
  by the leader uuid like a `Write`** (#228, #241): judged at apply, a stale or foreign caller is
  refused in place; an accepted one raises `first_seq` and every node compacts lazily when its
  walk reaches the slot. paros runs no application and takes no snapshot; record bytes are
  opaque.
- **The leader uuid is the writer fence** (#241): `SetLeader(new, old)` is a compare-and-set,
  `Write` and `Truncate` carry the uuid, and the core's term counter never reaches a data-plane
  reply (a client sees `JournalView`; an operator's `Inspect` shows the term). The journal trusts its clients to draw fresh uuids: a reinstated uuid wins .
- **A trim-point jump** (`Message::TrimmedTo`) recovers a below-floor node: it carries a floor
  and the journal state, no bytes and **no ballot**; the promise never moves.
- **One ballot, one leader**: only the node that a ballot names leads at it, so a leader moves
  only by an election.
- **Election gap fill**: a new leader re-proposes every reported slot *and* fills every
  unreported slot below its frontier with a `Noop`, because pipelining can strand a slot no one
  would ever propose again, freezing the chosen prefix cluster-wide.
- **The allocator frontier is durable by construction**: a leader records every round it opens
  (`record_own_round`).

# Configuration GC and retirement

Group: Reconfiguration. Status: verified 2026-12-17.

Every configuration a matchmaker returns costs the next candidate a Phase-1 quorum of it, and its
acceptors cannot be shut down while a candidate may still ask them. **Garbage collection** (GC)
raises the matchmakers' watermark so they never return the configurations below it again
([MMP §3.4]). A configuration may be forgotten only when **no future leader can need its Phase-1
quorum** to learn a value it may have chosen ([MMP §3.5]). In paros a leader's floor is
**effective only once a matchmaker quorum acked it durably**; only then are the old members
**retirable**, and a node honors `Retire` only with that floor as evidence.

## 1. Problem

Without GC, `H_b` grows with every reconfiguration, and every old acceptor must stay up for ever.
With a wrong GC rule, a value is lost. [MMP Appendix D] walks a DPaxos execution where GC lets a
leader miss an already-chosen value `x` and choose `z`: a committed value is overwritten. The
`node/gc.rs` module doc gives the paros shape of the same bug: the new members had not learned
the prefix, a leader GCs and dies, and the next candidate's Phase 1 finds nothing at a slot the
old configuration chose, so it fills the slot with a `Noop`.

## 2. Model

- The Matchmaker Paxos model ([matchmaking.md](matchmaking.md) §2).
- A leader at ballot `b` with configuration `C_b`, elected over `H_b`, has an election **fence**
  `F = next_slot − 1`: the highest slot any promise reported.
- Acceptors only vote; a learner keeps what it learns in a learned log apart from the votes
  ([replica tier](replica-tier.md)). The leader carries the **floor point** on its beats (the
  (f+1)-th highest durable watermark of the learners), and an acceptor raises its **acceptor
  floor** to it and drops its votes below.

## 3. Roles and state

| Role | State | Durable? |
|---|---|---|
| Leader (`Collector`) | the fence, the prior configurations `H_b`, the acceptor floors reported by `C_b`, the matchmakers that acked the floor | no |
| Matchmaker | the GC watermark `w` | yes, before it acks |
| Node | `last_member_ballot`, its belief and the ballot it is bound to (`acceptors_since`) | no |
| Operator (the tenant coordinator in a cell) | the effective watermark it read from the leader's `Inspect` | no |

## 4. Normal flow

1. **Covered.** The leader waits until a Phase-2 quorum of `C_b` reports an acceptor floor past
   `F` (`Collector::covered`, from `HeartbeatAck.floor`), and until `f + 1` learners of `C_b`
   reported every slot up to `F` (`ColocatedNode::floor_point`, from
   `HeartbeatAck.chosen_watermark`, or from the replica tier). After a move, the second part waits
   for the catch-up of the new members.
2. **Request.** It sends `GcRequest(b)` to every matchmaker of the current generation, and re-sends
   it on the driver's cadence (`ColocatedNode::resend_gc`) to each matchmaker that has not acked
   it, also after the floor is effective, until every matchmaker of the generation holds it (as
   frankenpaxos does, #1853 (stale registrations)).
3. **Ack.** Each matchmaker deletes every registration below `b`, raises `w` to `b` durably, and
   acks with its durable watermark.
4. **Effective.** On a matchmaker quorum of applied acks the floor is effective
   (`GcStep::Effective`), and the leader names the retirable acceptors: the members of `H_b`
   outside `C_b`. A refusal never counts, whatever floor it reports ([MMP §3.4]: f + 1
   `GarbageB`). The refuser serves a later generation, and a majority of that generation can
   still hold a lower floor ([`specs/tla/handover-gc/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover-gc/): `collector_watermark` breaks
   `FloorCarried`, `collector_applied` holds). A refusal that names a later set teaches it, and
   the tally starts over there; a set that names a matchmaker outside the leader's pool is
   learned only once the pool grows.
5. **Retire.** The operator reads the watermark from `Inspect` (`gc_watermark`) and sends `Retire`
   with it. The node checks `ColocatedNode::may_retire` and shuts its journal down. The first
   `Retire` is refused `unchecked`: the node asks the matchmakers which registrations name it
   (`ColocatedNode::check_retirement`), and the operator asks again.

```mermaid
sequenceDiagram
    participant L as Leader (b, C_b)
    participant M as Matchmakers
    participant Op as Operator
    participant X as Old member (in C_old only)
    Note over L: a Phase-2 quorum of C_b holds acceptor floor > F,<br/>f + 1 learners of C_b hold every slot up to F
    L->>M: GcRequest(b)
    M->>L: GcAck(w = b), durable
    Note over L: quorum of acks: floor effective; X retirable
    Op->>L: Inspect
    L->>Op: gc_watermark = b
    Op->>X: Retire(watermark b)
    X->>M: retire check on b: which registrations name X?
    M->>X: none above b
    Op->>X: Retire(watermark b)
    Note over X: six legs hold: shut down
```

## 5. Recovery flow

- **A lost request or ack.** The leader re-sends; a lost message only stalls GC.
- **A matchmaker missed the floor and its leader is gone.** Only a leader asks for its floor, so
  that matchmaker goes on reporting the collected configurations. A candidate that hears two floors
  sends the highest one to each matchmaker that answered with a lower one
  (`ColocatedNode::pass_floor_on`, departure M13); a leader that moves does the same. Without it, a collected configuration whose
  members are gone can keep every candidate from winning, so no leader comes to raise the floor.
- **The leader is deposed before the quorum.** It never reports the floor effective, so nothing
  is retired. The next leader collects at its own ballot.
- **A new matchmaker generation.** The tally restarts for the new set
  (`Collector::reset_for_generation`); a request for another generation is refused.
- **A refused retirement.** The node answers why (`RetireRefusal`, for example
  leader, member, stale, unchecked or not collected); the operator re-reads `Inspect` and asks again. The reason is only a diagnosis;
  the decision is `may_retire`'s.

## 6. Why it is safe

[MMP §4.5] maps the paper's three scenarios to the log's regions. paros discharges each for its
fence (the `node/gc.rs` module doc):

- **Above the fence (Region 3, Scenario 2).** Phase 1 found nothing accepted above `F` at a
  quorum of every configuration in `H_b`, so nothing was chosen there below `b`.
- **Recovered and gap-filled slots (Region 2, Scenario 1).** Every slot up to `F` is re-proposed
  or filled at `b` under `C_b`; once chosen, a Phase-1 quorum of `C_b` re-learns it.
- **At or below the fence (Scenario 3).** The condition is the paper's: every slot up to `F` is
  chosen, on `f + 1` learners that stay, and `C_b` is informed. A node takes an acceptor floor from
  any beat or `Nack` of the pool, so a floor alone can rest on the learners of an old configuration,
  which retire with it. So `f + 1` learners of `C_b` reported every slot up to `F`. A Phase-2
  quorum of `C_b` has an acceptor floor past `F`, and a member refuses a `Prepare` below its floor with a `Nack`
  that carries the floor, so any future Phase-1 quorum of `C_b` meets a member that informs the
  candidate. The controls `mm_gc_learned` (count chosen indices) and `mm_gc_early` of
  [`specs/tla/node/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/) break `Agreement`.

A floor is effective only once a matchmaker quorum acked it, so every future matchmaking quorum
meets that quorum, and the **maximum** watermark filters every future `H` ([MMP §3.4]). [MMP
Appendix A] extends the safety proof to the collected configurations.

**GC collects every record below the floor.** The floor routinely rises over the last
reconfiguration's record. Nothing needs it: a node campaigns with the configuration it stores,
never with one the registry names ([MMP §4.2]), and a matchmaker that refuses a stale stored
configuration names the newest registration it keeps (`MatchRefusal::Released`).

**Retirement carries the evidence.** `may_retire(w)` holds only when all six legs hold:

1. the deployment names matchmakers;
2. the node is not a member of the configuration it believes in force;
3. it is not the leader;
4. `w` is strictly above `last_member_ballot`;
5. its belief is bound to exactly `w` (`acceptors_since == w`);
6. every matchmaker of the set in force agreed, under that belief, that no registration at
   or above `w` names the node, and recorded it as retired (`registrations_checked == w`,
   #1002 (retire fence gaps)).

Leg 4 makes the other legs mean something; leg 5 makes leg 2 a fact: the belief is `C_w`, the
configuration the floor was computed over. The fence of leg 4 covers every configuration the
node was a member of *and* every one it registered that names it (`ColocatedNode::campaign`):
a registration stays in the matchmakers' histories whether or not the campaign went on, so a
candidate that abandoned at the matchmaking boundary (a refused campaign) is not retirable
below its own registration. That fence is durable (`WriteOp::RegistrationFence`, read back
through `Storage::registration_fence`), so a restart keeps it. Leg 6 covers the registrations
of *other* nodes: a node that missed a reconfiguration may register its stale belief above the
floor, and that belief may name a removed member. Every later Phase 1 then needs that member's
promise (with `q1 = n`, or a shrink that removes three members or more). Each answer to the
check names the highest registration naming the node (`MatchOutcome::Probed::named`),
and the fence rises to it. A quorum of answers is not enough (the TLA+ model of PR #1021): a
slow registration can reach a matchmaker after it answered. So the check
(`MatchPurpose::Retire`, tallied by `AgreementCheck`) asks every matchmaker of the set in force,
and a matchmaker that agrees records the node in its durable scalars
(`JournalScalars::retired`) before it answers. From then on it refuses every registration whose
configuration names the node (`MatchRefusal::Retired`), so no later Phase 1 can need the
node's promise. The answer echoes the check's floor (`MatchOutcome::Probed::retiring`), and
the node counts only an answer to its own check: a check raises no durable scalar, so a node
that restarts can draw the tag of a check of its earlier life on another floor, and that
check's late answer speaks of that floor only (#1686 (stale probe answer as a retirement
agreement)). Agreements of
one matchmaker generation never add up with another's, and the
retired nodes that every frozen member of the stop quorum holds cross a handover (option (b) of
#1002, decided on 2026-11-11, and on 2026-11-12 for every matchmaker; pruning dead beliefs was
not chosen). A completed retirement is in every report. The record of a check that did not
complete stays behind: a union would carry it next to a configuration in force that names the
node, and the successor would refuse every candidate ([`specs/tla/handover-scalars/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover-scalars/)). The
**operator's half** (#198): the watermark proves
every configuration below it forgotten, never that no configuration above it names the node. The
operator retires no node that a reconfiguration it asked for above the floor names, and asks no
check of one. Two operators can still do it: a check that fails at the one matchmaker that took a
reconfiguration naming the node leaves the matchmakers that agreed holding the node retired,
while that matchmaker still holds the reconfiguration. A node records which matchmaker holds
which node retired, from each `Retired` refusal; once those matchmakers leave its stored
configuration with no quorum, it stores the newest registration a refusal names instead (#1692
(no leader after a check of a named node), [`specs/tla/retire-takeover/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/retire-takeover/)). This rule is paros's,
not the paper's: [MMP] has no retirement record, and its configuration is the one a leader
chose.

**A released slot is not a retirement.** The leader's beat carries the floor it made effective
(`Heartbeat::gc_floor`). A node whose slot the coordinator released without a `Retire` keeps
answering the journal until `may_retire` holds on a floor it heard
(`ColocatedNode::may_retire_heard`); then its driver stops it. While the matchmakers have not
checked it, the node reports the heard floor (`NodeFeedback::retirement_unchecked`), and rule 6
of the journal controller (`paros-controller`) orders its `Retire` on that floor. The heard
floor is one that a leader made effective, so the model of the retirement is the `Shutdown`
step of [`specs/tla/node/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/), which needs an effective floor.
A lingering node whose other legs hold asks the matchmakers on its next beat
(`ColocatedNode::check_retirement_heard`), and the check is asked again on its own clock while
the node follows a leader.
A node that stopped at the release instead left every later campaign short of a promise
(witness `3055323747627105565 515957:2164842326828835157` on 2949e4e).

## 7. Liveness

- GC needs a matchmaker quorum, a Phase-2 quorum of `C_b` whose acceptor floor is above `F`, and
  `f + 1` learners of `C_b` that report every slot up to `F`. The leader itself must hold that
  prefix too, and it pulls what it misses. So GC waits until the new members caught up. The acceptor floors rise with the floor point, some beats after the learners report.
- Client commands go on during GC ([MMP §4.5]). GC adds no stall.
- The GC watermark waits on the acceptor floors of `C_b` (above). The acceptor floor is per node
  and says "these slots are chosen and their votes are gone here"; the GC watermark is per
  matchmaker and says "these configurations will never be returned again".

## 8. Costs

- One durable scalar per node (the registration fence) and one round trip to every matchmaker
  for each retirement (#1002 (retire fence gaps)). A node that a stale belief names stays up
  until a later leader raises the floor above that belief. A retirement waits while a
  matchmaker of the set is down. A retirement is final: a node that retired is never booked
  again, so a machine that comes back gets a new id ([`specs/tla/retire-fence` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/retire-fence), `Rebook = FALSE`).
  A node that left and did not retire is a spare again (departure M3). One more durable scalar per node, the checked retire mark, records it.

- One round trip to the matchmakers per leadership, off the critical path.
- [MMP §7.1]: old acceptors were collected within 5 ms, so the matchmakers returned one
  configuration; [MMP §4.5]: `H_b` almost always holds just the previous configuration.

## 9. In paros

| What | Where |
|---|---|
| The tally | `paros-consensus/src/collector.rs`: `Collector`, `covered`, `fold_ack`, `effective`, `GcStep` |
| The wiring and retirement | `paros-consensus/src/node/gc.rs`: `resend_gc`, `pass_floor_on`, `gc_effective`, `may_retire`, `may_retire_heard`, `check_retirement`, `fence_registration` |
| The registration check | `paros-consensus/src/matchmaker.rs`: `highest_naming`, `retire`; `paros-consensus/src/matchmaking/retire_check.rs`: `RetireCheck`; `paros-consensus/src/node/matchmaking.rs`: `hear_named`, `fold_retire_answer` |
| The retired record and its handover | `paros-consensus/src/matchmaker/state.rs`: `JournalScalars::retired`, `retired_in`; `paros-consensus/src/matchmaker/reconfigurer.rs`: `close_stop`; `paros-consensus/src/matchmaker/generation.rs`: the activation |
| The floor on the beat, and the fence at a campaign | `paros-consensus/src/node/replication.rs`: `broadcast_heartbeat`; `paros-consensus/src/node/election.rs`: `campaign` |
| A released slot that keeps answering | `paros-consensus/src/node/feedback.rs`: `retirement_unchecked`; `paros-controller/src/rules.rs`: rule 6; `consensus-sim/src/cluster/retire.rs`: `retire` |
| The matchmaker's watermark | `paros-consensus/src/matchmaker/state.rs`: `MatchmakerHardState` |
| The client | `paros-client/src/lib.rs`: `retire` |
| The node's answer | `paros-roles/src/node/operator.rs`: `retire_refusal` |
| The operator in a cell | `paros-coordinator/src/tenant/moves.rs`: step 3 of a move retires the old member with the watermark as evidence |
| The analysis | `docs/analysis/consensus/matchmaker-gc-and-generations.md` |
| The TLA+ model | [`specs/tla/matchmaker/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/matchmaker/) (#1200): scenarios 1 and 2, the effective floor and the retirement above it, with the controls `gc_early`, `retire_one_ack` and `retire_removed` |

**Judges today:**

- The models [`specs/tla/matchmaker/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/matchmaker/) (GC and retirement), [`specs/tla/retire-fence/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/retire-fence/),
  [`specs/tla/truncation-reconfig/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/truncation-reconfig/) and the trace spec [`specs/tla/node/RetireTrace.tla` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/RetireTrace.tla).
- `consensus-sim`'s flavors `Flavor::retirement` and `Flavor::retiring` and the walk moves
  `Action::Retire` and `Action::Admit` (`cluster/retire.rs`), with the sites
  "cluster: a matchmaker raised its GC watermark" and "cluster: the operator retired a node".
  The walk never names a removed node id again.
- Controls refused by the trace check: `Mutant::EarlyGc` (`MatchmakerTrace.tla`) and
  `Mutant::RetireUnchecked` (`RetireTrace.tla`).
- Core probes of `node/gc.rs` ("gc: a refused ack teaches the successor", "gc: a refused ack
  names a set outside the pool"; the second is reached by the late matchmaker of
  `Flavor::handover`, `Flavor::late_matchmakers`) and
  `node/matchmaking.rs` ("gc: every matchmaker agreed the node may retire").

**Divergences from the sources:**

- [MMP §3.4] sends `GarbageA` and shuts acceptors down. paros adds the operator's `Retire`, judged
  by the node against the evidence: a node can miss a configuration that names it, so its belief
  alone proves nothing (M1).

The departures from Matchmaker Paxos that this card touches are entries of
[`paper-departures.md`](../../design/paper-departures.md): M1 (every matchmaker checks a removed
acceptor), M2 (the records cross a handover as a meet), M3 (a node that left is a spare again), M11 (a node replaces a
configuration held dead for a retired node) and M13 (a candidate passes a GC floor on).

## 10. Pitfalls

- **"Installed, therefore deletable."** The DPaxos rule overwrites a chosen value
  ([MMP Appendix D]). In paros it would be a `Noop` gap fill over a chosen value, two values for
  one slot (the `node/gc.rs` module doc). paros waits for `C_b` to hold the prefix.
- **Reading the configuration in force from the registry.** An ordinary leader's GC erases the
  last reconfiguration's record, so a candidate that reads its configuration from the histories
  can be elected under a superseded configuration. paros reads none: a node campaigns with the
  configuration it stores ([MMP §4.2]).
- **Retiring a current member.** A node can be a member of `C_w` without having heard it: a spare
  whose `Prepare` and beats never reached it. Without leg 5 it
  honored a `Retire`; the sweep's recipe `11365151955225522550 [(4114, 1006316943509197070)]` on
  `ee9d078` shut down node 5 of `C_9` (#165, commit `8cf2984`).
- **A reconfiguration above the floor.** A configuration that re-adds a node may be registered and
  not yet heard. Retiring that node loses a member for good; a grid's column never decides again
  (#198, commit `65ac850`).

## 11. Relatives

- [Matchmaking and Phase 1 over every configuration](matchmaking.md): the `H_b` GC keeps small.
- [Reconfiguration as a round change](reconfiguration.md): what makes old members.
- [Matchmaker generations and handover](matchmaker-generations.md): the watermark crosses a
  handover.
- [Election, P2c merge and gap fill](election.md): the fence and the gap fill GC relies on.
- [Replica tier](replica-tier.md): why acceptors stay learners.

## 12. Sources

- [MMP] Whittaker et al., *Matchmaker Paxos: A Reconfigurable Consensus Protocol*:
  `docs/references/papers/matchmaker-paxos/transcript.md` §3.4 (how), §3.5 (when), §4.5 (in
  MultiPaxos), §7.1, Appendix A (GC safety), Appendix D (the DPaxos bug).
- frankenpaxos: `docs/references/frankenpaxos/05-matchmaker-reconfiguration.md` §4 (the three
  scenarios).

[MMP]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §3.4]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §3.5]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §4.2]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §4.5]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §7.1]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP Appendix A]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP Appendix D]: ../../references/papers/matchmaker-paxos/transcript.md

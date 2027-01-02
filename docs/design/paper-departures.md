# Departures from the papers

paros builds each protocol as its paper gives it (the root `AGENTS.md`, "Follow the papers").
This page lists the rules of the code on `main` that Compartmentalized Paxos or Matchmaker Paxos
does not give: a rule that replaces a rule of the paper, or a rule where the paper says nothing.
Each entry gives the paper's text, the paros rule, the reason, and the check that decides it (a
check that passes with the rule and a control that fails without it), or, for an older entry, says that it
has no control, and why. A check named `specs/tla/<folder>/` is a hand TLA+ model at commit
`301b57d`; a new entry's check is a simulation judge, and the entry says that no model checked it.

A PR that adds a departure adds its entry here, with its check. A PR that removes one removes its
entry. A knowledge card (`docs/knowledge/concepts/`) points to
the entry and does not repeat it. Numbers are never used again.

## Compartmentalized Paxos

The source is "Scaling Replicated State Machines with Compartmentalization" (Whittaker et al.,
2021; `docs/references/papers/scaling-rsm-compartmentalization/transcript.md`, here SRSM), and
the frankenpaxos code where the paper is silent (`docs/references/frankenpaxos/`). The paper has
one configuration, no disk fault and no compaction (§3.5 proves a static system), and
frankenpaxos never compacts or reconfigures a compartmentalized deployment. So every rule of
paros for a change of members, a disk fault or a compaction is paper-silent.

- **D1. The pair of a round follows the slot and the round.** SRSM §3.1: the leader "sends the
  Phase2a to a randomly selected proxy leader". frankenpaxos counts the proxy round robin, one
  step for each `Phase2a` (our reading of `getProxyLeader` in `Leader.scala`, which
  [`specs/tla/grid-recover/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/grid-recover/) models), and its proxy draws the column at random
  (`randomWriteQuorum`). paros: at a ballot of round n, a leader sends slot s to pair k = s + n,
  proxy `k % proxies` and column `(k / proxies) % cols` (`AcceptorConfig::column_of`,
  `proxy_of`). A driver may name another proxy, no proxy (`Delegation`, D10) or another column
  (`ColocatedNode::propose_in`). Why: the core has no random source, and each new round moves a
  stalled slot to the next pair, so the slot meets every pair, in the rounds in which the leader
  skips no proxy leader (D14) and no column (D19). Check: [`specs/tla/grid-recover/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/grid-recover/)
  (`live`, `live_three`, `live_wide` pass; the controls `live_counter`, a counter that moves one
  step for each `Phase2a`, `live_lockstep` and `live_fixed` fail). Decided in #1787
  (Compartmentalized C1). The leader skips a proxy leader that is behind (D14) and
  a late column (D19).
- **D2. Below the leader's chosen watermark, a replica learns from a peer.** Paper-silent. As in
  frankenpaxos, a new round proposes nothing below the leader's chosen watermark. paros adds two
  rules: the leader ignores a `Recover` below that watermark (frankenpaxos does not read the
  slot of a `Recover`), and a replica that lost the `Commit` of such a slot learns it from
  another replica (`node/recover.rs`, `node/replication.rs`, `replica/catch_up.rs`). Why: no
  round decides that slot again, so a replica that missed it has no other source, and a
  `Recover` below the watermark asks for a round that cannot help. Check:
  [`specs/tla/grid-recover/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/grid-recover/) (`live` passes; the control `live_nopeer`, with no learn from a
  peer, fails). No control turns off the rule on `Recover` alone: it only saves a round.
  A replica below the floor of its peer takes the peer's trim point and the client table there, in
  many round trips when the table is large. The peer answers it at one trim point until it jumps,
  also when a truncation moves the floor of the peer on (`HeldPoints`,
  `replica/catch_up/held_points.rs`). A hold ends when the replica asks for no later page for 200
  ticks. Why: at the moving floor, the replica starts again after each
  truncation, never reports a higher watermark, and GC waits for it for ever (M9). It is safe because the
  slots below a trim point are chosen and their state never changes. Check: the test
  `a_client_table_crosses_while_each_round_trip_moves_the_floor` (it fails when the peer answers
  at its floor), the test `a_learner_with_little_patience_heals_from_peers_that_held_other_points`
  (it fails when a hold lasts as long as the replica asks), and journal-sim, where such a seed is red in the judge `settle`. No model
  checked it (question 7 of #1949).
- **D3. A proxy leader forgets rounds.** Paper-silent; frankenpaxos keeps a done round for ever.
  paros: a proxy forgets the rounds below the leader's chosen watermark, which each delegation
  and each beat of the leader carries, and the rounds of a ballot below a later one. It ignores
  a delegation below its highest ballot, and a delegation below the watermark at a ballot no
  higher than the last one whose leader taught the watermark (`proxy_leader.rs`). A later leader
  that reaches the watermark of an earlier one teaches it again, so its rounds below it are
  forgotten too. The leader beats its
  proxies, so that a proxy forgets the rounds of a leadership that ended. An acceptor ignores an
  `Accept` below its floor, and nobody sends an `Accept` again, so no round waits on it. Why:
  the memory of a proxy stays bounded. Forgetting only drops state, as a crash does, so the
  trace spec keeps the rounds and the code never decides them (`Fanout` of
  [`specs/tla/node/Node.tla` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/Node.tla)). Check: [`specs/tla/proxy-leader/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/proxy-leader/) (`code`, `code_any`, `live_beat`
  pass; the controls `reopen_nogate`, a forgotten round opened again, and `live_stale`, a late
  beat that forgets a round of a later ballot, fail; `reach_forget` and `reach_beat` show that
  the rule runs). In that model a proxy forgets only when the watermark moves; the watermark that
  is taught again has no model yet.
- **D4. A delegation carries its configuration.** Paper-silent: the paper has one configuration.
  paros: on a Matchmaker Paxos deployment, the `Accept` that delegates a round carries `C_b`,
  and the proxy counts its quorum over that configuration, with no belief of its own. Why: a
  proxy that judged over a configuration it believes could count a quorum of the wrong
  configuration and send a false `Commit`. Check: [`specs/tla/proxy-leader/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/proxy-leader/) (`code` passes; the
  control `code_belief`, a proxy that keeps the configuration of its first delegation, fails).
- **D5. A read has a basis, a fence and a seal.** Paper-silent: SRSM §3.4 has one configuration.
  paros: a reader reads on the basis of a won leadership (its configuration and ballot). An
  acceptor's `PreReadAck` carries its read fence, and an answer whose fence is above the basis
  is not counted. The round ends once the rest of its row holds no quorum, and its reads try again
  on the newest basis that the reader has. The reader keeps the acceptors that refused on its
  basis, and a read that names no row goes to a row that they do not stop
  while there is one (`AcceptorConfig::read_row`): an acceptor can promise a campaign that never wins.
  In the same way it goes past an acceptor that left a round with no answer for
  `READ_SILENT_TICKS`, until that one answers any question. SRSM §3.4 lets a reader ask any
  row, so this changes no safety rule: the judges are `READ_PAST_SILENCE` and `ROW_SERVES` of
  consensus-sim (`cluster/silent.rs`), and no model checks it. The read index
  is the maximum watermark raised to the basis's fence. Two rows of a full-column grid never meet, so a Phase 1 of ballot b takes one promise in each row of
  each older configuration of `H_b` (the seal, #1209 (seal each row of a full grid),
  `AcceptorConfig::has_phase1_seal`). Why: a read on an old configuration can miss a write of a
  new one. A replica refuses a `Read` on a basis older than its own (`ReadRefused`) and names
  its basis: that is how a reader learns a newer basis, not a safety rule. A round that expires
  with no quorum asks the replica for its basis too, since every member of an old basis may be
  gone. Check:
  [`specs/tla/reads/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/reads/) (`grid_full_seal`, `grid_full_seal_others` pass; the control `grid_full`,
  with no seal, fails) and [`specs/tla/read-replica/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/read-replica/) (`client_stale`, `client_grid` pass; the
  control `client_no_fence`, with no fence on the answers, fails). In these models one answer
  above the basis ends the round; the rule that goes on without the refusal has no model yet.
- **D6. The vote watermark counts faulty votes and the floor.** SRSM §3.4: `w_i` "is the largest
  log entry it has voted in". paros: the watermark is the highest of the last vote, the last
  faulty vote (CTRL) and the slot below the compaction floor (`Acceptor::vote_watermark`). Why:
  a disk fault and a compaction are outside the paper; a faulty vote is a vote the acceptor
  cannot read, and the floor stands for the votes it dropped. Check: [`specs/tla/truncation/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/truncation/)
  (the invariant `WatermarkCovers`; the control `watermark_votes`, a watermark of the votes
  alone, fails). The model always counts the faulty votes, so no control leaves them out.
- **D7. The acceptor floor follows the replicas.** Paper-silent: SRSM has no compaction (the
  transcript of §3.3 says nothing on a floor). The rule comes from Matchmaker Paxos §3.5
  scenario 3 and the `persistedWatermark` of frankenpaxos's matchmaker acceptor. paros: each
  learner reports a watermark that an fsync covers, the leader carries the `f + 1`-th highest
  report on its beats (the floor point), an acceptor drops its votes below it, a campaign asks
  Phase 1 from the acceptor floor, and a replica below the point heals from a peer replica or
  jumps to a peer's floor (`TrimmedTo`) (`node/watermark.rs`, `replica/report.rs`,
  `replica/catch_up/serve.rs`). Below its floor, an acceptor refuses a campaign, where
  frankenpaxos answers "already chosen". Nothing else raises an acceptor floor: a node that
  compacts its own log, or that jumps, is one learner, so its acceptor keeps its votes until the
  floor point passes them (the control `floor_top`, a floor at the highest single report, fails).
  A leader opens no round and no repair below the floor of its own replica
  (`ColocatedNode::settled_floor`): those slots are chosen, and its replica holds only what they
  folded to. This has no control, because it proposes less and changes no vote.
  Each report and each raise of a floor is a sync, so neither moves on every beat (`Limits::mark`).
  They move on one beat of `Limits::report_beats` (100 in paros-journal, five seconds), and sooner
  when a promise page of slots waits, when the memory cannot get below `Limits::window_bytes`
  without them, or when the leadership still waits for its GC (a beat with no `gc_floor`). Between
  two moves a learner repeats its last synced report, and the leader its last floor. The leader makes
  its floor before the reports of the same beat come, so a floor follows one move later. The price: a
  vote stays for up to two periods or two pages, and a new store of a replica counts as whole a
  period later. frankenpaxos spaces the reports of its Multi-Paxos replicas by entries
  (`sendChosenWatermarkEveryNEntries`: 1,000), and the leader of its Matchmaker Multi-Paxos asks for
  the watermarks when a GC starts (`ExecutedWatermarkRequest`). paros also counts beats, because a quiet
  journal must drop its last votes too. This moves a floor later, never higher. Check:
  `few_reports_cost_few_syncs` and `a_gc_that_waits_needs_no_reporting_beat` in `node/tests/`, and
  the flavors of consensus-sim, which report on one beat of three (`LIMITS`), or sooner with small pages or no memory: the oracle `FLOOR_HELD` still
  catches `Mutant::FloorOfTwo` there, and `Cluster::converged` still sees each GC end.
  A replica of a tier can lose its disk and be seated again, empty, under its `ReplicaId`. So the
  leader counts each place of the tier at its answer to the latest beat, also when that report is
  lower, and only answers to beats of its own ballot (`Heartbeat::beat`, `ChosenWatermark`). A
  node keeps its highest report: a node that lost its disk comes back under another id. Neither
  paper nor frankenpaxos covers a replica that comes back empty; frankenpaxos keeps the highest
  watermark of each replica. The leader may count the lost store until it hears an answer to a
  beat later than every beat that the lost store answered: this is the one loss that the rule
  covers. The cost: after an election or a move, a report counts only once its replica answers the
  new ballot. So with a tier of f + 1 replicas, one replica that is down holds back the floor point
  of a new ballot, and GC with it (`gc_covered`), until that replica answers again; a tier
  of 2f + 1 avoids it. Check of this part: the walks `seated_again` and `seated_again_moved` of
  consensus-sim. The oracle `FLOOR_SEATED` turns red when the leader keeps the highest report, and
  when it counts a report to an earlier ballot. `Log.qnt` has the loss as a step (`Lose`) and
  follows both walks.
  On a matchmaker deployment the floor point never passes the leader's own chosen prefix
  (`ColocatedNode::floor_point`), and a leader that jumps past its prefix and past its acceptor
  floor stops leading (`end_past_floor`), because a trim point names no ballot. A member then
  campaigns after two ticks with no leader (`SOON_TICKS`, liveness only). A candidate does the same
  when its `Prepare` asked from below a floor that it did not know, and when a handover of the
  matchmakers stopped its `MatchA` and it learns the new set: neither campaign could win. In
  frankenpaxos the acceptor answers such a `Phase1a` with its persisted watermark, and the campaign
  goes on; here it ends, so the next one must not wait. Check: election-sim judges that one leader
  stays after the faults stop. Why: a leader that a later
  ballot deposed may not know it, and its members learn slots of the later ballot from the
  `Commit`s. A floor point there makes the later configuration drop its votes for learners that
  retire, and GC (M9) covers only the slots below the fence. The own prefix of a leader is chosen
  at or below its ballot, so the Phase 1 of each later ballot found it, below that fence. So GC also
  waits for the leader's own prefix, and a leader that a replica of its tier passes pulls the slots
  that it misses, also when no client writes (`on_chosen_watermark`). Check of
  this part: the three tests of `node/tests/gc.rs` over `an_old_leader_beats_on`, and the walk
  `old_leader` of consensus-sim, where the oracle `FLOOR_HELD` turns red without the bound on the
  floor point. Check of the pull: `node/tests/gc_tier.rs`. No model checked it. Check of the rest: [`specs/tla/replica-watermark/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/replica-watermark/),
  `replica-watermark-ballots/` and `replica-watermark-live/` (the controls `live_top`, a
  campaign from the highest single report, and `report_before`, a report before the log is on
  disk, fail). The rule holds while at most f of the f + 1 learners that report a slot fail. A
  floor says nothing on which configuration these learners are in, so GC asks more before an old
  configuration goes (M9).
- **D8. A configuration names its f.** SRSM sizes each tier from f (§3.1: "≥ f+1 proxy
  leaders"). paros keeps one f in each configuration: by default the failures that its quorum
  system tolerates at that size (2 for five members), and a lower one where the operator names it
  (`AcceptorConfig::try_with_failures`). It refuses a tier of f members or fewer, and a tier of one
  (`ShapeError::RoleCountOfOne`), also when f is 0. Why: the floor point (D7) and the tier sizes
  read it. A journal declares that it survives the loss of a minority of its stores, so with a
  lower f the `f + 1` learners of a slot can all be in that minority. Check: the test
  `a_chosen_slot_survives_the_loss_of_two_stores_of_five`, and `Mutant::FloorOfTwo` of
  consensus-sim, which the oracle `FLOOR_HELD` catches with five members;
  `replica-watermark/` checks the floor point with `Keep = f + 1`.
- **D9. A batcher follows a hint to the leader.** SRSM §4.1 is silent on a change of leader;
  frankenpaxos's batcher asks the leaders who leads when a batch comes back. paros: a batcher of
  paros-journal follows the hint of the node that gave the batch back. When a client sends again
  a request that the batcher already sent, the batcher sends that copy to every node of the
  journal: the node that leads takes it, and the batcher follows the first hint that a refusal of
  the copy names (`paros-journal/src/task/batcher.rs`). This is frankenpaxos's question to every
  leader, asked with the copy itself. The handle numbers the copies of a request from 1
  (`Packet::Submit`), so the batcher tells a copy that the handle sent again (a higher number)
  from an older copy that the network brought late, whatever the delays of the network. A
  handle with no batcher sends its resend to every node itself, as a frankenpaxos client sends
  to every leader on a timeout (`paros-journal/src/handle.rs`). A request that ends with no
  reply (its call timeout of silence, D22, or a caller that drops the call) counts as silence too: the first
  copy of one later request of that handle goes to every node, and a batcher sees it as copy 2;
  a batcher also asks every node with a copy above 1 whose request it did not see before. Else a
  caller that gives up before a resend would leave a batcher with a leader that is gone. After
  silence both also ask the matchmakers and the controllers for the feedback of the matchmakers
  (M16), and learn the addresses it names,
  because every node they know may be gone for good: frankenpaxos has a fixed list of leaders
  and does not meet this case. Why: a hint costs no round trip, a down leader gives no hint, and
  one copy to every node reaches the leader whatever number of nodes are down. A batch can then
  land twice; the client table runs each request once, and answers a copy of the client's last
  request with the outcome of its first run. A copy to every node goes alone in its batch, so
  during a change of leader each client resend, and the next request after a silence, costs one
  slot and one packet to each node. A leader proposes no copy of a request that a slot it proposed
  at its current ballot holds, above the first slot it knows chosen: that slot is chosen with the
  request or the leader leaves the ballot, so the copy would only take a slot behind the writes of
  other clients (`paros-journal/src/task/node.rs`, `not_in_flight`; check: the judge `answered`,
  red on a slow disk with three writers without it). Check: [`specs/tla/batcher/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/batcher/)
  (`batch` passes; the control `table_none`, with no client table, fails), the judge `once` of
  journal-sim, and its judge `answered`: a write sent while the journal is settled in one
  leadership gets its answer within the call timeout of its handle. The time in which data moves for the
  write does not count (D22).
- **D10. Some rounds run on the leader.** SRSM §3.1 sends every `Phase2a` through a proxy
  leader. paros runs a round colocated on the leader, whatever proxy the driver named, in two
  cases (`ColocatedNode::proxy_for`):
  - A round under the open fence of a move. This is a safety rule: the leader holds each
    decision until the fence is covered, and a proxy would decide on its own tally and pass the
    hold. Check: [`specs/tla/zero-stall/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/zero-stall/) checks the hold (the control `read_carry_nohold`, with
    no hold, fails), and [`specs/tla/node/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/) never delegates under an open fence (the guard
    `phase[b] # "fence"` of `Delegate`). No control of `node/` removes that guard: the rule it
    protects is the hold, which `zero-stall/` checks with its control.
  - A round below the leader's first unchosen slot (a CTRL repair). This is a rule of liveness:
    the delegation would carry a watermark above its slot, and the proxy would ignore the round.
    A proxy decides nothing, so who runs such a round does not change safety. No control: the
    probe "phase2: a round inside the leader's chosen prefix runs colocated" must be reached by
    the coverage gate of consensus-sim.

  A driver may also run a round colocated or name its proxy (`Delegation::Colocated`,
  `Delegation::To`); [`specs/tla/node/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/) lets a leader run each round either way.
- **D11. A replica sends its result batches to the unbatchers in turn.** SRSM §4.2: "the replica
  sends a result batch to a random unbatcher". paros: each result batch goes to the next
  unbatcher (`UnbatcherTurn`, `replica.rs`). Why: the core has no random source, and a turn
  spreads the load the same way. No control: which unbatcher answers does not change what it
  answers; [`specs/tla/batcher/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/batcher/) checks the scatter (the control `scatter_lane`, an unbatcher
  that reads the lane at once, fails).
- **D12. A leader fills the slots up to the vote watermarks it hears.** SRSM §3.4 says only that
  the replica waits until it executed the entry. A vote of an earlier ballot outside the new
  leader's promise quorum (an orphan) is reported by no promise, and on an idle log no client
  writes its slot again, so a read at a replica waits for ever. The reader may be the only party
  that counts the orphan. paros: each member reports its vote watermark on its `HeartbeatAck`,
  and a settled leader proposes a `Noop` into each slot past its frontier up to a watermark it
  hears, one page of `FILL_PAGE` (64) rounds at a time, whatever the recovery page: a member's `HeartbeatAck` at its ballot, its own
  acceptor's watermark when it answers a `PreRead`, the index of a linearizable read it holds,
  and on each tick the highest index of a held linearizable read (`fill_to_watermark`,
  `node/quorum_reads.rs`, `node/replication.rs`; #1709 (orphan vote blocks reads), #2158 (slow fill
  of old empty slots)). Check:
  [`specs/tla/reads-live/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/reads-live/) (`live` passes; the control `live_no_fill` fails); the model feeds the
  fill only from the beat acks. A held read (`HeldReads`, `quorum_read.rs`) and a reader's read
  (`reader.rs`) also expire, where the paper's replica waits: a memory bound like D3, with no
  control, since the driver owns the client's timeout and asks again. A held read expires after
  `READ_TTL_TICKS` ticks that count (D22). A reader's read expires after the window that its driver gives
  (`Reader::with_window`): the journal gives the length of a call, so an acceptor on a slow disk
  can answer late.

- **D13. A faulty record makes Phase 1 wait for a full quorum of answers that qualify.** Neither
  paper has a disk fault: Phase 1 ends on a quorum of promises of each configuration of `H_b`
  (MMP §3.2). paros follows Protocol-Aware Recovery (CTRL): an acceptor reports a slot whose
  record it cannot read as `faulty`, not as empty (`acceptor.rs`). The leader may decide such a
  slot only when a full Phase-1 quorum of answers that qualify holds in every configuration of
  `H_b`; on a grid an answer of each column must qualify. Until then a repair probe keeps asking
  (the module doc of `proposer.rs`, `proposer/probe.rs`), and a faulty record of a chosen slot is
  repaired from a learned copy, never from a peer's vote. D6 covers only the faulty votes of the
  vote watermark. Why: a faulty report counted as no vote lets a new leader fill a chosen slot
  with a `Noop`. Check: [`specs/tla/ctrl-grid/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/ctrl-grid/) (`two_one`, `drop_first_two` and `drop_first_lead`
  pass; the controls `grid_majority`, `plus_one`, `tally_none`, `two_current`, `damage_drop`,
  `repair_peer` and `drop_first` fail), [`specs/tla/ctrl-grid-majority/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/ctrl-grid-majority/) (`majority`) and
  [`specs/tla/ctrl-grid-restart/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/ctrl-grid-restart/) (`grid4_restart`).
- **D14. A leader skips a proxy leader that is behind.** SRSM §3.1 sends each `Phase2a` to "a
  randomly selected proxy leader" and says nothing of one that is down; frankenpaxos counts them
  round robin and skips none. paros: a proxy leader answers each beat of the leader
  (`ProxyHeartbeatAck`) with the number of the beat and with what its links carry (D22), and a leader hands no round to one while
  another one answered a newer beat. The slots of the one it skips go round the others, and it gets
  them again once it answers the newest beat too. With none ahead of the others, the pair rule (D1)
  stands (`node/proxies.rs`). Why: with one proxy leader of `p` down or slow, one slot in `p`
  waits for a new round, so the leader campaigns again for as long as the clients write. The
  rounds alternate: the leader skips in one round and not in the next one, in a pattern that gives
  each slot every pair in `2 * proxies * cols` rounds (`round_skips`). Without that, a proxy leader that answers first and
  reaches no acceptor takes every slot of every round. No timeout
  is part of the rule: a round ends too late when it outlasts the shortest patience of any
  learner, which the leader does not know. The cost: in the rounds that skip, a proxy
  leader whose answers always come a beat after the first ones gets no slot, also when it is fast
  enough for a round, so the nearest ones carry the load alone. A smaller difference has the same
  effect in the part of a beat before the others answer. At most two
  rounds in a row do not skip: a leader that starts there campaigns once or twice before it skips.
  A longer run costs too much, because each campaign can read a long log. A proxy leader contributes nothing to a
  decision, so the choice changes no safety rule. Check: the walk `lost-proxy` of `consensus-sim`,
  with the controls `DeafToProxies` (the leader hears no answer), `PromptBeats` (an answer hides
  that the proxy leader is slow), `DeafToReturned` (a proxy leader that comes back gets no
  slot) and `FirstTakesAll` (the leader skips in every round). No model checked it yet (#1949 (questions for a model check)).
- **D15. The replica tier of a journal keeps its size, a lost replica starts again empty under
  its index, here or on another machine, and the nodes still learn.** SRSM §3.3 has a fixed set of
  replicas and no disk fault; frankenpaxos never replaces a replica. MMP §5 lets one add or remove a
  replica at any time, and a new one copies its state from another. paros-journal: every
  configuration names as many replicas for the life of a journal (L35 of `known-limits.md`). A replica whose store is lost is formatted again under the same index
  (`JournalConfig::replica_config`) and catches up from the nodes of its pool; it holds no
  promise and no vote. The leader may count the lost store until the replica answers a later
  beat (D7). The shard of the tier (`shard::replicas`) keeps all its replicas but `f`. A lost
  replica that reported is no copy of it, from before its new store exists (`shard::lose_replica`) until it
  durably reports again as much as it ever reported. So the fault engine never takes the stores
  of `f + 1` replicas that stand behind a floor point, also when one of them started again. The
  sealed state of a store, of a node or of a replica, is its copy of every slot below its floor,
  so the fault engine counts damage there as the loss of this copy of each of those slots. The
  nodes do not make up for such a loss: a node that missed the `Commit`s of a slot below the
  floor point holds neither the slot nor its vote. Control: the unit test
  `a_lost_replica_is_no_copy_until_it_holds_what_it_reported`; without the rule, the engine
  takes a second replica before the first one learned again, and acknowledged slots are gone
  (#2078). #1949 (questions for a model check) holds the question of the lost store. Each node keeps its
  learned log beside the tier (the module doc of `replica_node.rs` says why a node stays a
  learner). Why: a replica is named by its index (`ReplicaId::replier_of`, the rows of a read),
  so the tier keeps its indexes. Check: journal-sim runs a tier of two or three replicas on most
  seeds, on machines of their own that take every fault of the level, and its judges hold; the
  mark `journal-sim: a replica with a lost store learned again` shows a lost replica that learns
  from the nodes, and the mark `paros-journal: a lost replica holds again what it reported` one
  that is a whole copy again. The example `replicas` of paros-journal runs a tier with no fault.
  **A replica moves under its index**, with a generation, as a helper does (D21). Two stores of one
  index exist then, and two rules keep the slots behind the floor point. The task of the old place
  answers nothing more from the moment when it knows of the new one, so the leader counts one of them
  in each ballot. And its machine deletes the old store only when the new one durably holds as much:
  until then the old one gives the new one the slots that no other learner has
  (`Packet::FormerHolds`, `Packet::ReplicaHolds`, `ReplicaNode::hear_former`). Why: `f + 1` learners
  reported a slot before the acceptors dropped their votes on it, and an old store can be the
  last that holds it. The machine of the leader can learn of a move late, or not at all while its
  reads get no answer. The leader then beats to the old place, hears too few replicas, and never ends
  a change of members. So a replica that moved and hears no leader for two controller beats tells
  each node where it is (`Feedback::ReplicaAnnounce`), as a new node does. Only silence counts in
  that wait (D22): it is longer while data moves to the replica. The node keeps the place in its
  own address book, where the highest generation wins; the tasks of its machine still end only when
  the machine itself reads the move. Check: in journal-sim one program in four reads the moves only
  about once in 5 seconds while the faults run, and the judge `places` is red when a leader that heard the new place goes on with the
  old one (control: `Break::KeepsOldReplicas`). The client tests of parosd move the replicas while the
  first machine is stale (`an_open_journal_goes_on_when_its_first_machine_is_stale`).
  Check of the two stores: parosd-sim stops the machines of one or two replicas until the cell moved
  them, and gives them back before the new ones copied the log; its judge "former store" is red with
  the control `Break::DeletesFormerStores`. Half of the seeds of journal-sim move a silent replica
  while the faults run. In half of the losses of `seated_again` and `seated_again_moved`
  (consensus-sim) the old store stays and gives its slots back. No model has the two stores
  (#1949).
- **D19. A leader skips a late grid column.** SRSM §3.2 makes every column a write
  quorum and needs one whole column to be left; it does not say how the work reaches that column.
  frankenpaxos draws the column at random for each `Phase2a` and avoids none. paros: a member
  answers each beat of the leader (`HeartbeatAck`) with the number of the beat. A column counts as
  its slowest member, and it is late when that member is two beats or more behind the one of
  the best column. The leader gives no round to a late column. The slots of that column go round the
  others, and it gets them again once its member answers. With one member down and one slow in the
  other column, the slow column gets every slot (`node/columns.rs`). The delegation of a round names its column (`Message::Accept`), so a
  proxy leader fans out to that column and counts its votes only; it derives none. Why: a column
  decides only with every member, so with one member down, one slot in `cols` waits for a new
  round, and the leader campaigns again for as long as the clients write.
  The choice changes no safety rule. The round of a slot at a ballot has one column, which
  the leader records, and a decision still needs every member of it. Each column of `C_b` meets each
  row of `C_b`, and a later Phase 1 needs a row of every configuration that its history holds. So it
  meets the column that decided, whichever one the leader picked, also after a change of members. A member
  that joins counts from the first beat that it is sent.
  With proxy leaders the rounds alternate as for D14 (with none the leader skips in each one): the leader skips in one round, and the pair rule
  stands in the next one. An answer to a beat does not show that a proxy leader reaches the
  member. A column with such a member decides nothing, and it would take every slot when the
  other column has a member that is only slow; the pair rule moves each slot past it. The cost: a
  member whose answers come two beats late or more gives its column no slot in the rounds that
  skip, also when it is fast enough for a round, and a leader that starts in a round that does
  not skip campaigns once or twice before it skips. Check: the walks `lost-member` and
  `lost-member-direct` (no proxy leader) of `consensus-sim`, with the controls `AnswersForTheLost` (the leader never knows that the member is
  late), `PairColumn` (a proxy leader derives the column), `SkipsEveryRound` (the pair rule never
  stands), `PairRuleInTurns` (on `lost-member-direct`: the leader skips only in turns) and `DeafToTheReturnedMember` (the column of a member that comes back gets no slot). No
  model checked it yet (#1949 (questions for a model check)).

- **D16. Under a majority, Phase 2 asks every acceptor.** SRSM §3.1: the leader must "send at
  least f + 1 Phase2a messages to the acceptors", and its `3f + 4` messages for each command
  count `f + 1` of them; frankenpaxos draws a thrifty quorum of `f + 1`. paros: under
  `QuorumSystem::Majority` the `Accept` of a round goes to every member of the configuration,
  and the round is decided on a majority of the answers (`phase2_addressees`,
  `membership/quorum_system.rs`: "any subset large enough may answer"). A grid asks one column
  only (D1). This is inside the "at least" of the paper, and it is not the count of the paper.
  A proxy leader sends `2f + 1` `Accept`s and gets up to `2f + 1` answers. A leader that runs
  the round itself and is a member sends `2f` and counts its own vote (`node/phase2.rs`). Our
  reading of why: a proxy leader has no timer and sends nothing again, so with `f + 1`
  addressees one silent acceptor stalls the slot until a new round. The entry records a rule
  that is older than this page. No control: whom a round asks changes no safety rule, a decision
  is still a Phase-2 quorum of votes at one ballot.
- **D17. A proxy leader tells every node, the leader included.** SRSM §3.1: the proxy leader
  "notifies the replicas", and the leader handles two messages for each command. paros: the
  `Commit` of a proxy leader goes to `Audience::Learners`, which is every node of the pool: the
  members, the spares and the removed nodes (`proxy_leader.rs`, `contract/message.rs`). A
  driver with a replica tier sends it to the replicas too: `ReplicaNode::step` takes it, and
  paros-journal does so (`task/proxy_leader.rs`, `task/node.rs`; D15). The leader counts no vote of a round that it delegated, so this
  `Commit` is how it learns the decision, as any learner does (`node/phase2.rs`,
  `node/learn.rs`). So the leader handles three messages for each command as proposer and
  learner, not two: the command, the delegated `Accept` and the `Commit`. Its node has other
  roles, which add messages. As an acceptor of the round's addressees it gets the `Accept` of
  the proxy leader and answers it. With no replica tier it sends the results too
  (`answer_clients`, `node/learn.rs`). Why: every node of the pool is a learner, "so every
  replica keeps the chosen log" (`Audience::Learners`). The entry records a rule that is older
  than this page. No control: a `Commit` carries a value that a Phase-2 quorum already holds.
- **D18. A read result does not go through an unbatcher.** SRSM §4.2: "Read unbatching is
  identical to write unbatching. After executing a batch of reads, a replica forms the
  corresponding batch of results and sends it to a randomly selected unbatcher." paros: a
  replica holds a `Read` until it executed the index of the read, then surfaces it as a
  `ReadState`, and its driver answers the client (`quorum_read.rs`, `replica_node.rs`,
  `reader.rs`). Only the results of writes go to an unbatcher (D11). The code records no
  reason. The cost in the journal: a node sends one answer for each read
  (`paros-journal/src/task/node.rs`), so the unbatchers take no read load off it. The entry
  records a rule that is older than this page. No control: who carries an answer does not
  change the answer.
- **D20. A handle passes over a silent batcher.** SRSM §4.1: clients "send commands to a random
  batcher". The paper does not say what a client does when that batcher is down. paros: a batcher is
  silent when a copy of a request that it got has no reply after a re-send period of silence (D22; or after the last wait of
  the call, when that is half a period or more), and for ten periods after that (`SILENT_RESENDS`, `paros-journal/src/handle.rs`). The handle draws each
  batcher at random among the ones that are not silent. A reply to the last copy of a request ends
  the silence of its batcher. When two waits on one ticket send copies, a reply wakes one of them, and
  the other one calls no batcher silent for a copy that left before that reply. The silence can also come from the leader or an unbatcher, so when
  every batcher is silent, the handle draws among all of them. Why: with one machine of a cell
  down, one batcher in three is down, and each request that draws it waits for a re-send period, for as
  long as the machine is away. With the rule, only the requests that draw it when its silence ends wait. A
  handle that sends one request and ends (one `parosctl journal write`) remembers no silence, and
  a caller that drops each call before half a period teaches the handle none. The choice
  changes no safety rule: a batcher orders nothing, and the client table runs each request once
  (D9). Check: the judge `silent batchers` of journal-sim, red with the control
  `WriterBreak::ForgetsSilence`.
- **D21. A proxy leader, a batcher or an unbatcher moves under its index, with a generation.** SRSM
  §3.1 says that failures are "mitigated by fast reconfiguration", and gives no way to replace a
  machine of these three roles; frankenpaxos has fixed lists. paros-journal: the **generation** of a place counts the
  machines that had it, and the highest one wins (`config/places.rs`). The journal controller
  names a helper whose machine is dead for the failure detector of the network
  (`Network::is_dead`). The program that runs the
  journal starts the next one elsewhere and tells its tasks and its handles, which change the
  address while they run (`JournalConfig::move_task`). A message of a proxy leader also carries
  its place (`Packet::FromProxy`), so that an acceptor answers the sender, as in the paper, also when
  its own list is old. Why: with no replacement, the lost machines add up until no batcher is
  left. The number of helpers, the pair rule (D1) and the ballots do not change. The choice
  changes no safety rule: a helper holds no state that survives a crash, so a new one is a restart at another
  address. A replica holds a store, and D15 gives its rules. Two that run under one index are safe: each decides a round only on a Phase-2 quorum
  of votes that it got itself, and the client table runs each request once (D9). A task with an old list
  loses time, since its packets go to a machine that is gone. Check: journal-sim loses these
  tasks for good and moves them while the clients write; its judge `places` is red with the
  control `Break::KeepsOldList`. In a cell, the control journal books the new place (`cell.md`, "The
  tasks of a silent machine"): parosd-sim stops machines one after the other, and its judge "whole
  again" is red with the control `Break::NeverReplaces`.
- **D22. A wait counts only silence.** Both papers say nothing of the length of a wait or of a slow
  link. frankenpaxos has fixed timers, and draws the one of `Recover` at random and long. FoundationDB
  fails a connection only when no byte came within its timeout (`connectionMonitor`,
  `FlowTransport.actor.cpp`), and we take that rule. paros: a tick of a node counts only when no
  data moves on the links to the peers that it waits for (`ColocatedNode::waits_for`,
  `paros-consensus/src/links.rs`). While data moves, the clocks of the election, of the new round
  and of the repair stand still, the beats go on, and no value goes a second time. The network
  tells what moves (`Network::moving` of paros-journal), and a proxy leader tells the leader of its
  own links in its answer to a beat (D14). The rule holds also for a request of a handle, a
  batcher, a read and a page of the chosen log that a peer pulls. The task that holds a request tells the handle with a
  small packet that it is on its way (`Packet::Underway`). A lost message must still end a wait:
  messages arrive in order, so once a link carried all that can wait on it in both directions, the
  message or its answer is lost. So the clocks also go on by one tick for each share of
  that amount. Why: two machines share one connection. On a link of 640 KB/s a value of 1 MiB takes
  longer than an election timeout, so each round ended before its copy arrived and put one more copy
  of every open value on the link, and no leader stayed (#2331 (large writes on a slow link)). The
  rule changes no ballot, no quorum and no vote: it moves only the time at which a node acts.

  **A disk that works is not silent.** The rule holds for a disk as for a link. The store moves its
  data in pieces of 256 KiB at most and counts them (`LearnedStorage::progress` of paros-journal). A
  piece is far below what a slow disk moves in 3 s: a durable write costs its bytes twice, for the
  write and for its sync, and the stores of a machine share its disk. A node that waits for its disk
  repeats its beat, or its answer to one, while the count goes up, and says no more 3 s after the
  last piece (`paros-journal/src/task/disk_wait.rs`). The answer to a beat carries the count
  (`HeartbeatAck::disk`), and the leader counts it as one more link to that member: a vote that
  waits for a slow disk is late, not lost. A new leader sends its beat first. It hands out the
  values that it recovered in the next batch, and takes no write of a client before the beat left.
  The beat repeats the last report and the last floor, and the learned records that wait for a sync
  go on waiting (`task/relaxed.rs`): else its followers hear nothing until a large write is durable.
  In a disk wait a node or a replica also takes the packets that come, and tells the handles that
  their calls are on their way. It keeps 1024 of them. Above about four writes of the largest size
  it loses the packets that carry records, as the network does above its own bound, and still takes
  the small ones. One persist holds about four large writes too, beside the learned records that
  waited. So a vote waits for three such amounts at most, and the leader counts the disk of a member
  over as many bytes. Why: a batch of 9 MiB takes 1.5 s on a disk of 6 MB/s, longer than an election
  timeout, and each new round wrote every open value again (#2333 (large writes on a slow disk)).
  FoundationDB answers its failure monitor from a task that waits for no disk; a node of paros is
  one task.

  Check:
  `paros-journal-moonpool/tests/slow/link.rs`, a journal over slow links with records of 1 MiB, where
  no node may campaign once the journal took a record, and the control `Judges::DeafLinks`, nodes that do not
  hear that data moves, which is red; `tests/slow/large.rs` beside it, a journal on slow disks with records of
  2.5 MB, where no node may campaign either, with a control for each rule: `Judges::DeafDisks` (nodes that
  do not hear that their disk moves), `Judges::SilentDisks` (a leader that does not hear the disk of its
  followers) and `Judges::LateBeats` (a beat that waits for the first large write). Each one is red. The walk `slow-links` of `consensus-sim` puts the safety oracles
  over clocks that stand and go on. No model checked it: the question is on #1949 (questions for
  a model check).

## Matchmaker Paxos

The source is "Matchmaker Paxos: A Reconfigurable Consensus Protocol" (Whittaker et al.;
`docs/references/papers/matchmaker-paxos/transcript.md`, here MMP), and frankenpaxos's
`matchmakermultipaxos/` where the paper is silent. The paper has no disk fault, no crash for good
and no compaction beyond its GC, and it does not say how an acceptor that a reconfiguration removed
learns that it may stop. paros follows the paper for the matchmaking phase (f + 1 `MatchB`, a
refusal counts as no answer), Phase 1 over every configuration of `H_b`, GC with f + 1 applied
`GarbageB` ([`specs/tla/handover-gc/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover-gc/)), GC scenario 2 for Region 3 and scenario 3 for Region 1
(a Phase-2 quorum of `C_b` whose acceptor floor is above the election fence, and `f + 1` learners
of `C_b` that hold the slots below it: the floor is how the leader informs that quorum, MMP §3.5
and §4.5, #1781 (GC scenario 3), M9), and a configuration chosen
from outside (§4.2: the journal controller is the owner, `consensus-rules.md`, "The stored
configuration"). A node also takes a configuration from a matchmaker's `Released` refusal
(M4). Region 2 uses scenario 3 too (M9). The departures:

- **M1. A removed acceptor stops only after every matchmaker checks it.** MMP §3.4: once f + 1
  matchmakers answered `GarbageB⟨i⟩`, "those acceptors can be shut down" (§4.5: "Old configs shut
  down"). paros: a removed node shuts down only when the six legs of `ColocatedNode::may_retire`
  hold. The last leg is a retirement check that **every** matchmaker of the set in force answers: no
  registration at or above the floor names the node. Each matchmaker that agrees records the node as
  retired, durably, before it answers, and refuses every later registration that names it
  (`MatchRefusal::Retired`). The node's registration fence (`last_member_ballot`) is durable. Why: a
  campaign with a stale configuration can register above an effective floor and name the node; every
  later Phase 1 then needs its promise. A quorum of answers is not enough, since a slow registration
  can reach a matchmaker after it answered. Check: [`specs/tla/owner-config/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/owner-config/) (`all` passes; `paper`,
  `all_notomb`, `quorum` and `read_paper` break `Electable`) and [`specs/tla/retire-fence/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/retire-fence/)
  (`ask_all_tomb` passes; `fence_none`, `fence_volatile`, `fence_durable`, `ask_quorum` and
  `ask_quorum_tomb` fail). The node counts only an answer that echoes the floor of its own check
  (#1686 (stale probe answer as a retirement agreement)): no control, because every answer that
  agrees comes with a durable record (`node/tests/retire_fence.rs` pins the guard). A node
  records which matchmaker refused for which node (`RetiredHeard`). A leader refuses a move onto
  a configuration that those refusals leave with no matchmaker quorum, and a node refuses such an
  order or adoption (`ReconfigureRefusal::Retired`): that configuration can not register while this set of matchmakers
  is in force. The
  node picks no other configuration from the refusal. With no leader, or while rule 2 holds on
  `LeadershipMoves`, the journal controller gives a node a configuration that a matchmaker keeps registered (rule 1b, `Order::Adopt`,
  `ColocatedNode::adopt_registered`; #1692 (no leader after a check of a named node), #1875 (the
  owner orders a node directly)). Check: consensus-sim `retiring` heals the no-leader state
  of #1692 (`HEALED`); the control `Mutant::NoAdopt` drops each adoption and turns `HEALED` red.
- **M2. The retirement records cross a matchmaker handover as a meet.** The paper says nothing on
  it, as for M1. paros: the successor set keeps a node retired only when every frozen member of the
  stop quorum holds it retired (`close_stop`), and a member that activates replaces its own records.
  Why: a check that did not complete leaves a record at some matchmakers, while a configuration in
  force can still name the node; a union would carry that record, and the successor would refuse
  every candidate (PR #1820 (handover carries only completed retirements)). For the same reason, what
  a node heard of these records (`RetiredHeard`, M1) lasts for one generation: a node that learns a
  later set forgets it, and takes no refusal of another generation. Without that, a leader refuses
  a move that every matchmaker takes. Check: consensus-sim `retiring-handover` moves the journal onto a
  spare that a handover freed (`REFUSED_BY_A_QUORUM`), and the control `Mutant::KeepsRefusals` turns it
  red. For the meet:
  [`specs/tla/handover-scalars/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover-scalars/) (`named` passes; `named_union`, `named_keep` and `named_merge`
  fail).
- **M3. A node that left is a spare again, unless a matchmaker holds it retired.** MMP reuses
  an acceptor across configurations ("Configs may be reused across rounds"), and so does
  frankenpaxos. paros adds one leg, from M1: a node that retired, or that any matchmaker holds
  retired (`MatchmakerFeedback::retired`), is never booked again, since the matchmaker refuses
  each registration that names it. Any other node that left, voted or not, can be booked again
  (#1711 (a spare again), #1718 (a spare stays a spare), then strict settle rule 5, #1746:
  `journal-controller.md`, "What a controller and a node remember"). So the journal controller
  retires a node that left only when a matchmaker holds it retired, a check marked it, or its caller
  wants the node out of the journal (`Spares::leaving`: a cell that gave its seat to another machine);
  an operator may retire one. A node on the machine of a member is no spare, and it waits.
  Why: a node that did not retire keeps its promises and its votes and answers each Phase 1 that
  needs it, so a new configuration that names it takes nothing away; only the tomb leg keeps a
  retired node out. Check: [`specs/tla/retire-spare/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/retire-spare/) (`Spare = "unvoted"`: the model has no
  votes, so it books any removed node that runs; `spare_unvoted_small` passes,
  `spare_unvoted_reach` shows that a node whose fence is above 0 is booked again) and
  [`specs/tla/retire-fence/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/retire-fence/) (`spare_again` passes; the control `spare_again_no_tomb`, with no
  tomb leg, fails).
- **M4. A matchmaker refuses a stored configuration that every GC floor passed.** MMP §4.2 lets any
  configuration campaign. paros: a matchmaker refuses a belief bound below its GC floor whose
  configuration it keeps no registration of (`MatchRefusal::Released`), and the refusal names the
  configuration in force, which the node stores (#1808 (refuse a stale stored configuration)),
  unless the `Retired` refusals it heard leave that configuration no quorum (M1). Why:
  the faults may have taken the members of that old configuration for good, and its registration
  above the floor would leave every later Phase 1 short. Check: [`specs/tla/owner-config/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/owner-config/) (`stale`
  passes; the control `stale_none` breaks `Electable`).
- **M5. A candidate drops a configuration that only abandoned ballots registered.** Paper-silent:
  MMP §3.2 needs a Phase-1 quorum of every configuration of `H_b`. paros: a candidate drops a
  configuration when each ballot that registered it lies between the watermark and its own ballot
  and the owner of that ballot promised it with a testimony below that ballot (the field `won` of
  `Message::Promise`, the highest ballot the owner won Phase 1 at, durable as
  `WriteOp::Phase2Opened` before its first `Accept`). The candidate sends its `Prepare` to such
  owners too. A history page keeps each owner's lowest registration of each configuration, so the
  candidate sees every owner (PR #1064 (gone-node gap)). Why: a ballot that never won holds no vote,
  and a stale campaign whose members are gone for good would stall every election. So a vote on the
  disk of its owner proves the testimony: when a crash keeps the vote of a half-written batch and
  loses the testimony, the store raises it at the boot, and the core refuses to boot without it
  (control: `Mutant::BareWin` in consensus-sim). Check:
  [`specs/tla/abandoned-ballot/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/abandoned-ballot/) (`phase2_two` and `phase2` pass; the controls `phase2_noguard`, with
  no promise guard on the win, and `page_owners`, a page that misses an owner, fail) and
  [`specs/tla/node/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/) (`mm` passes with `Gone = "won"`; the control `mm_gone_any` fails).
- **M6. Phase 1 bypassing seals the old configurations.** MMP §3.6, §4.4: a leader at `(r, id, s)`
  moves to `(r, id, s + 1)` with `C_new` and runs Phase 2 at once. paros sends a fence `Prepare` of
  the step to each prior configuration, decides nothing at the step until a Phase-1 quorum of each
  promised, and GC and a second move wait for the fence (`node/reconfigure.rs`,
  `ColocatedNode::proxy_for`, D10). Why: with the leaderless reads of Compartmentalized Paxos (SRSM
  §3.4), a read on `C_old` misses a value the step chose on `C_new`. Check: [`specs/tla/zero-stall/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/zero-stall/)
  (`read_carry_hold` and `chain_gc_reads_carry` pass; `read_carry_nohold`, `read_carry_no_read_hold`
  and `gc_nofence_hold` fail; `read_carry_hold` is a long check that CI does not run) and
  [`specs/tla/node-move/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node-move/) (`mm_move` passes in CI; the control `mm_move_nohold` fails).
- **M7. One owner runs a matchmaker handover, and its first write closes at a majority.** MMP §5
  stops `M_old`, sends its state to `M_new` as the initial state, chooses `M_new` by Paxos over
  `M_old`, and lets the stale matchmakers point to their successors, with the successor kept in a
  name service. It does not say who runs the handover. paros: the journal controller owns each
  handover (`MatchmakerReconfigurer`, after the `Reconfigurer` role of frankenpaxos), a `Stop` names
  no target, each run draws a run id for its decree ballots, and the first write closes at a
  majority of the target (frankenpaxos writes to every member); the owner sends the bootstrap to the
  other members until each serves the set. The frozen matchmakers keep the link to the successor,
  and no name service keeps it, until a frozen matchmaker that the cell wants out is released: the
  controller releases it once every member of the set in force serves that set (item M5 of
  `paros-controller`, #2451 (a matchmaker that works can leave)). From then on, the publication of
  the set in force (item M3) tells a node or a matchmaker that believes an older set where the set
  in force is: the controller is the discovery service that the paper assumes (MMP §2.1). A matchmaker store keeps an identity mark, so a lost store never
  serves under its id again. A later owner gives the members of a chosen set the bootstrap again
  from a frozen majority of the set before, when no majority serves it: a refusal that names the chosen set turns
  the run to it, and a run whose decree adopts another owner's set sends its own reconstruction as
  that set's bootstrap (#1841 (a later owner cannot bootstrap a chosen set again)). Why: with the
  write to every member, a stopped set whose target lost a member never finishes; a store that
  boots empty can take a bootstrap again and lose a registration; with the first write at a
  majority, a chosen set can lose holders after its owner stops. Check: [`specs/tla/handover/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover/)
  (`handover` and `live` pass; `live_every`, `live_one`, `lost_reboot` and `frozen_serves` fail),
  [`specs/tla/decree-restart/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/decree-restart/) (the run id) and [`specs/tla/handover-heal/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover-heal/) (the owner's heal rules,
  each with its control) and [`specs/tla/handover-rebuild/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover-rebuild/) (`rebuild*` and `knower` pass,
  `norebuild`, `knower_two` and `noholders_two` fail).
- **M8. A leadership ends on a timer or on an order.** Neither paper ends a leadership on a
  timer: a leader stops when a higher ballot preempts it. five rules of paros end one on a timer or an
  order, and each only resigns (`ColocatedNode::become_follower`): no promise and no record changes.
  - `CheckQuorum` (#95 (CheckQuorum), `node/authority.rs`, `proposer/authority.rs`): a window of
    one election timeout that closes with no Phase-2 quorum of acks resigns. Why: an idle leader
    that is cut off from its quorum sends no `Accept` whose `Nack` could depose it, so it stays
    leader for the whole partition and admits proposals that cannot be chosen. The controller
    reads the missed acks of the window. Check: [`specs/tla/check-quorum/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/check-quorum/) (`safety` passes; the
    controls `never`, `never_missed` and `double` fail).
  - The repair timeout (CTRL §4.2, `REPAIR_TIMEOUT_ELECTIONS` in `node.rs`): a repair probe that
    stays blocked for three election timeouts resigns, so another node can try (D13).
  - The move timeout (`tick_move`, `node/reconfigure.rs`): a move whose matchmaking or fence
    Phase 1 stays open for an election timeout ends the leadership, and a fresh campaign covers
    every configuration with a full Phase 1 (M6).
  - A leader outside its configuration (its own reconfiguration removed it, or it won an election
    from outside) ends its move and its recovery, then refuses each new batch, waits for its open
    rounds and resigns (#122 (removed leader), `ColocatedNode::tick`,
    `ColocatedNode::propose_in`, `recover_by_new_round` in `node/recover.rs`), so that a member
    leads the new configuration. The refusal makes the wait end under a load that never
    stops; a round that never decides ends the leadership at the election timeout. Check: no
    model yet (#1949 (questions for a model check)); `consensus-sim` judges it
    (`REMOVED_LEADER_ENDS`, the control `Mutant::UndrainedLeader`).
  - The controller orders a leader to step down past a stranded node (`ColocatedNode::step_down`,
    rule 2 of `paros-controller`), while a matchmaker set is in force and the fresh nodes hold a
    Phase 1 quorum. Check: [`specs/tla/stranded/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/stranded/) (`belief` passes; the control
    `outside` fails). The model reads the belief of the node; the rule reads the configuration
    of its next campaign (`NodeFeedback::next_member`), which no model checked yet (#1949
    (questions for a model check)).
  - The controller orders a leader to step down past a registration above it that no node above
    the leader campaigns for, and the node campaigns above it (`MatchmakerFeedback::registered`,
    rule 2 of `paros-controller`; #1880 (registration above the leader)), while the fresh nodes
    hold a Phase 1 quorum of the configurations that the campaign must cover and that the
    controller sees. frankenpaxos leaves
    such a registration until the next round change, where a `MatchmakerNack` makes the leader
    campaign above it. Check: no model yet (Pierre, 2026-12-21); journal-sim judges that every
    registration ends after the faults stop.

  The repair timeout and the move timeout have no control: each one only ends a leadership, as a
  crash does, so safety never rests on it, and the simulations judge the liveness.
- **M9. GC covers Region 2 with the acceptor floors (scenario 3), not with scenario 1.** MMP §4.5
  maps "Scenario 1 → Region 2 (after choosing its commands)". paros asks one thing for every slot
  at or below the election fence (the highest slot that a promise reported, so Regions 1 and 2): a
  Phase-2 quorum of `C_b` reports an acceptor floor above the fence (`Collector::covered` in
  `collector.rs`, the module doc of `node/gc.rs`). Why: one rule covers both regions, and a learn
  writes no vote at an acceptor (#1817 (a learned log apart from the votes)), so only the floor makes a Phase-2 quorum of `C_b` refuse
  a `Prepare` below it. It is stricter than the paper: GC waits until the learners persist and
  report the slots of Region 2. For scenario 3 the paper deploys `2f + 1` replicas that no
  configuration names, and asks that `f + 1` of them hold the prefix. In a cell with no replica
  tier the learners are the members, and they retire with their configuration. So paros also asks
  that the floor point over the learners of `C_b` is above the fence (`gc_covered` in
  `node/gc.rs`, #1962 (GC lets the last copies go)). Without it, the floors of `C_b` can rest on
  the learners of the old configuration, and these retire with the last copies. The oracle
  `GC_HELD` of consensus-sim judges it, and the walk `slow_learners` turns it red without the
  rule. No model checked it. Check of the first part: [`specs/tla/node/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/) (`mm` passes with `Gc = "floor"`; the
  control `mm_gc_learned`, which asks a Phase-2 quorum of `C_b` to have learned each slot below
  the frontier, and `mm_gc_early` fail).
- **M10. A matchmaker answer and a promise come in pages.** MMP §3.2: a matchmaker computes
  `H_i = {(j, C_j) | j < i, C_j ∈ L}` and replies `MatchB⟨i, H_i⟩` in one message. paros cuts the
  answer into pages, and the candidate asks again from a cursor (`Matchmaking::accepts`,
  `matchmaking.rs`). A page leaves out a registration when a later one of the window carries the
  same configuration, except the lowest of each owner (M5) (`history_page` in `matchmaker.rs`,
  #570 (election duel outlasts the recovery tail)). A `Promise` is paged the same way (`PROMISE_BATCH`), and while the
  candidate pages, it sends keep-alive `Prepare`s to the acceptors that already answered
  (`node/election.rs`), so that their election clocks do not fire. Why: a message stays bounded, and a leaderless cell
  that registers one ballot for each failed campaign does not make every later matchmaking cost
  one round trip for each earlier campaign. Phase 1 asks a quorum of each
  configuration, so a repeated configuration adds no constraint, and the fold of `H_b` is the
  same. Check: [`specs/tla/abandoned-ballot/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/abandoned-ballot/) (`page` passes, a long check that CI does not run;
  the controls `page_owners`, a page that misses an owner, and `page_newest`, a page that keeps
  only the newest record of a configuration, fail).
- **M12. A node is a spare only once a scrub read its whole store.** Neither paper says anything on
  it: both take stable storage that keeps what it wrote. MMP reuses a node that left (M3). paros: a
  node reports in its feedback that its store is whole (`Feedback::Node::whole`) once a scrub read
  all of it, with no damage found, in a pass that began after the store opened and after the node
  last left its configuration (`Storage::scrub`), also when it joined and left between two scrubs,
  and each entry that the store knows to be damaged
  is written again: a vote, a learned record, also one above the chosen prefix, and the sealed
  state. Damage that only a merge of the files removes also keeps the store from being whole until
  the merge is done. A store that learns of damage after that pass takes its report back: a new
  pass with no known damage in any of its steps must end first (`Scrubbed::Damage`). The journal
  controller offers only such a node as a spare (`spares` in `task/controller.rs`), and it counts
  only a report that the node made outside the configuration that it believes: a node that left
  reports as a member until a beat of the leader tells it, and that report covers no damage that
  struck since. It asks again before the call of a move leaves (`send_proven`): an answer that takes
  the report back stops the move, and so does a spare that the move adds and that did not answer:
  its disk may have been wiped after its last report, and the failure that the target tolerates
  stays for the old members. A report can still be older than a stay in a configuration that
  the controller never heard of, for as long as the policy takes it for fresh. The operator of journal-sim names only such a node in a move. Why: rot
  can strike the store of a node while it is out of every configuration, and nothing reads that
  store until a move names it again. The move then counts the damaged record as a copy, and a
  learned record can be left with 1 clean copy of 3. A member's scrub finds rot while its peers
  still hold the record; a spare's scrub must end before a move counts on it. Check: no model (the
  models take stable storage). journal-sim compares each report of a whole store with the records
  that the simulated disk surely reads wrong (`under_test/whole.rs`), and a scrub that hides
  damage turns it red (`a_node_whose_scrub_hides_damage_turns_red`). A report is false too while
  the node misses a slot below the floor that damage took with its sealed state
  (`a_node_that_hides_its_lost_floor_turns_red`). `under_test/offers.rs` judges each move that a
  controller sends against the reports that it took, and a controller that counts the report of a
  member turns it red (`a_member_taken_for_a_spare_turns_red`). Settle rule 5 asks every
  spare to report a whole store. A spare that still owes this pass scrubs at every beat with a
  larger budget (`SCRUB_EVERY` in `paros-journal-moonpool`), and merges with a larger one too, since
  it serves no traffic: at the pace of a member, a pass over a busy store took longer than the quiet tail of journal-sim. After
  the pass it scrubs at the pace of a member: an idle spare does not read its disk at every beat
  for ever. A spare that waits for the write of a damaged record keeps that pace too, since no pass
  can count before it. So rot that strikes a spare after its pass is found as late as rot that strikes a
  member. At the pace of a member the node also rests after each scrub, 15 times as long as the
  scrub took and 10 s at most, for each store on its disk, so that a slow disk keeps time for the
  journals (`Tunables::scrub_rest`, `SharedDisk`). The price: rot on a slow disk is found later when
  the machine runs more stores. A store that knows of damage rests for itself alone, since only a
  later scrub learns of the repair. A replica rests in the same way. After a whole pass that found
  no damage, a node that owes no pass waits 2 s before the next one (`Tunables::scrub_pass_rest`), so an idle journal does not read its small
  store without end. The price: rot in such a store is found after about 2.5 s and not 0.5 s, and
  the space of dead learned entries comes back as much later. The wait is shorter than the 4 s of
  steady journal that end a run of journal-sim, so a run still reads each small store again after its
  last fault, when its disk reads a part of the store in less than about 0.25 s, divided by
  the number of stores on that disk. A node that owes a pass does not wait, and a scrub that found damage makes it owe one.
  Limit: a spare can hold a faulty vote of a slot past the end of the log (a late vote of a
  deposed leader that no quorum took). Only an accept at the slot or an acceptor floor past it
  drops that vote. A spare gets no accept, and the floor (a leader's floor point, carried on its
  beats) moves only when the journal chooses more slots. So such a spare stays not whole while the
  journal is idle, and a client write heals it. The quiet tail of journal-sim writes while a spare
  is not whole (`Settle::spares_not_whole`).
- **M13. A candidate passes a GC floor on.** MMP §3.4: the leader of ballot `b` sends
  `GarbageA⟨b⟩` to the matchmakers, and waits for f + 1 `GarbageB⟨b⟩`. Neither the paper nor
  frankenpaxos says what a matchmaker does that missed the message when that leader is gone.
  paros: a candidate whose matchmaker quorum reports two floors sends the highest one to each
  matchmaker that answered with a lower one (`ColocatedNode::pass_floor_on`), and a leader that
  moves does the same. A leader's tally still takes only a matchmaker that holds the leader's own
  floor. Why (#1917 (an old configuration registered again)): the matchmaker that missed the
  floor goes on reporting a configuration that the floor collected, and it alone still registers
  a stored configuration bound below that floor (M4). A candidate then finds the configuration
  below the highest floor and in an abandoned ballot above it, so it may not drop it (M5). When
  its members are gone, which the floor permits, no candidate wins, and only a leader sends a GC
  request again. The rule is safe because it invents no floor: a matchmaker holds a floor only
  because the leader of that floor could collect, and what may be forgotten is a fact about the
  whole cell. So the floor is also true for a member of a later matchmaker set, which that leader
  never asked: a handover keeps the highest floor for the same reason. Check: two TLC models, whose text and results are in the PR that
  added this entry; no other model checked it yet. Safety: `Abandon.tla` of
  [`specs/tla/abandoned-ballot/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/abandoned-ballot/)
  with the new step passes, and each new step is a GC step of the old model; the control, a
  candidate that sends its own ballot, breaks `Agreement`. Liveness: after the faults stop, one of
  two campaigns wins (`live` passes; the control `live_none`, with no such step, ends with no
  leader). The models leave these out or take them as given: the owner of an abandoned ballot still answers
  (M5 needs its testimony, so an owner lost for good can still stop every election), a floor is
  collected on a chosen value (scenario 1 of MMP §3.5), the matchmaker set does not change, no leader
  moves, and answers come in one page. The liveness model also makes Phase 1 one step, loses no
  passed request after the faults stop, and lets a campaign after the faults use only a
  configuration bound at its own ballot, so M4 refuses none of those campaigns there.
- **M14. A Prepare of a node outside the configuration does not restart a member's election
  clock.** Neither paper gives an election timer: both take the leader election from outside.
  paros: on a matchmaker deployment, a member restarts its election clock on a
  `Prepare` only when the candidate is a member of the configuration that the `Prepare` carries
  (or, with none, of the member's campaign configuration); a keep-alive of a paging campaign
  (#428) counts the same. A node outside its configuration restarts its own clock on any
  `Prepare` (`prepare_restarts_clock` in `node/acceptor.rs`). The promise is unchanged, and the
  plain deployment is unchanged. Why: a node outside the configuration waits two timeouts so that
  a member campaigns first (`election_window`). With several such nodes, each one's `Prepare`
  restarted the clock of every member, no member campaigned again, and each campaign was nacked
  by the next: in journal-sim (top 16937844895035511969) no node led for the whole quiet tail.
  Liveness rests on a driver whose election timeout grows after each lost campaign (the
  `Patience` of paros-journal, L34) and on M15: with a fixed timeout range and a paged campaign, the
  nodes outside the configuration end the members' campaigns, because no `Prepare` of a member
  reaches them. Check: no model checked the rule. journal-sim is
  the control: the seed has no leader without the rule; `node/tests/election.rs` pins the rule.
- **M15. A long campaign keeps the nodes outside its configurations quiet.** MMP §3: a candidate
  sends Phase 1 to the acceptors of the configurations in `H_b`, and to no other node. A `Promise`
  has no pages there. paros: while a candidate reads a paged `Promise` (M10), its keep-alive
  `Prepare` also goes to each node of the pool outside its configurations
  (`ColocatedNode::keep_paging_promisers`), and a `Nack` ends the work in flight only when it comes
  from a node that this work asks (`ColocatedNode::nack_counts`): for a campaign a member, or the
  owner of an abandoned ballot that did not testify yet (M5), and for a leader a member of its
  configuration, or of a prior configuration that its open fence or repair probe asks. The acceptor
  floor that a `Nack` carries is learned in each case. Why: any node of the pool may campaign, a
  spare too. A spare that hears nothing campaigns at a higher ballot and ends the campaign, and the
  next candidate reads the whole suffix again. The `Promise` of such a node counts toward no
  quorum, and the keep-alive asks it from a slot past every vote, so its page is empty. Its first
  keep-alive makes it promise the ballot and learn the configuration of the campaign, as a member
  does. A removed member that checks its retirement then starts that check again, so it may retire
  later. Check: the tests of `node/tests/matchmaking.rs` and `node/tests/reconfigure.rs` whose
  names hold `keep_alive`, `keeps_a_spare_quiet` or `a_nack_of`,
  `a_late_nack_of_a_spare_does_not_depose_the_leader`, and the journal simulation, whose settle
  judge turns red without the keep-alive.
  No model checked it.
- **M16. A task that hears no node asks the matchmakers and the controllers whom to contact.** Neither paper says how a
  machine that joins finds the live nodes: MMP §4 has an external service that knows them. paros: a
  node of paros-journal that knows no leader asks the matchmakers for their feedback at each announce
  period, as a handle and a batcher do after a silence (D9). It learns the addresses of the members of
  the newest registration and of the newest reconfiguration that each one keeps, and of the
  matchmakers of its set and successor, and announces itself to those nodes
  (`paros-journal/src/task/node.rs`, `learn_from_matchmaker`). The answer serves only to know whom to
  contact: the node takes no configuration, no ballot and no matchmaker set from it, and it counts in
  no quorum. The pool of the core grows by these names, and the pool decides only with whom a node
  talks and which names it knows: a configuration still comes from the leader, the owner, or a match
  answer or a refusal of the node's own campaign (M4). Why: when every node of its
  `JournalConfig` is lost, a new node knows no live node, and a refusal below the floor names no
  configuration, so the leader and the new node never meet. Check:
  `a_node_that_knows_only_lost_nodes_finds_the_members_through_the_matchmakers` and the journal simulation, whose settle judge turned red without it.

  The matchmakers that such a task knows may all be lost too: each handover replaces one, and the
  task saw none of the handovers. So a node, a handle and a batcher ask the controllers of the
  journal at the same time (`AddressBook::guides`), and a controller passes on the
  feedback with the newest set, the newest reconfiguration and the newest registration that it
  heard from a matchmaker (`paros-journal/src/task/controller.rs`, `guide`). The controller is
  the external service of MMP §4: each new node and each new matchmaker announces itself to it. The
  answer is the same feedback, and serves only to know whom to contact. The limit: the list of
  controllers of a `JournalConfig` is fixed. A task that knows only lost nodes, lost matchmakers
  and controllers that are down gets no answer: a call of a handle ends as unknown, the next one
  asks again, and the task goes on once one controller runs again at its address. A cell that
  replaces a controller gives the new one a new id and a new address, so a task whose controllers
  were all replaced needs a new `JournalConfig` (`known-limits.md`). Check: `a_read_finds_the_members_through_a_controller`,
  `a_batcher_with_no_live_matchmaker_asks_the_controllers`,
  `a_node_that_knows_only_lost_matchmakers_asks_the_controllers` and
  `a_controller_tells_a_task_what_the_matchmakers_said`.
- **M17. A stop answer comes in pages.** MMP §5: each matchmaker of the old set stops and replies
  `StopB⟨L_i, w_i⟩` in one message, and the proposer folds `f + 1` of them. paros: a `Stop` names a
  cursor (`ReconfigurePurpose::Stop { from_ballot }`), and the matchmaker answers one page of its
  frozen registry (`ReconfigureOutcome::Stopped { page }`, `JournalRegistry::page`). Each page
  carries the digest of the whole registry (`JournalRegistry::digest`), its watermark and its
  retired nodes. The reconfigurer takes a page only at the cursor it holds and only when the digest,
  the watermark and the retired nodes are those of the first page (`PagedRegistry::take`). It asks
  the next page at once, and a member counts for the stop quorum only once its last page is taken
  and the rebuilt registry matches the digest. A page taken restarts the stall clock. A walk that
  does not match its digest starts again. The values and the fold are those of the paper: a frozen
  registry never changes, so the pages of one member rebuild its `L_i`, and the stop quorum folds
  whole registries. Why: a registry grows with each campaign above the GC watermark, and one
  answer would pass the frame of the network (#1708 (packet above the frame limit), #1873 (page
  the handover registry)). Check: the
  handover model (`models/handover.rs`) pages each seed (one to three registrations a page),
  forges pages (a page that claims to be the last, a page that lost a registration), and checks
  that a counted registry is the one on the disk of its member (claim 11); the unit tests of
  `matchmaker/reconfigurer/tests.rs` whose names hold `stop_page`, `stop_walk` or
  `frozen_pages`. Without the cursor check or the digest check, the tests and the model fail.

  The bootstrap travels in pages too. MMP §5: the proposer sends `BootstrapB⟨L⟩` to each new
  matchmaker in one message. paros: `ReconfigurePurpose::Bootstrap { set, page }` carries one page
  of the folded registry, and a new matchmaker answers the cursor it asks next
  (`ReconfigureOutcome::BootstrapPaged`). It keeps the pages in memory, at most
  `Limits::bootstrap_transfers` transfers at once (`BOOTSTRAP_TRANSFERS` by default; a new one
  takes the place of the one fed least recently, and the paged walks of `consensus-sim` keep two), and writes the bootstrap only when its last page rebuilt a registry with the digest
  of the first page. So a pending bootstrap is durable only whole, as in the paper. A matchmaker that
  restarts asks the start again. A member that holds a bootstrap of the set answers `Bootstrapped`
  to any page of that set. The reconfigurer sends each member the page at the cursor it asked,
  and a cursor that moves restarts the stall clock. Check: the handover model forges bootstrap
  pages and checks that a pending bootstrap is the one the owner folded (claim 10); the unit tests
  of `matchmaker/tests.rs` whose names hold `in_pages`, `restarts_in_a_bootstrap`,
  `another_transfer`, `fifth_transfer`, `held_set` or `do_not_match_their_digest`, and of
  `matchmaker/reconfigurer/tests.rs` whose names hold `ten_pages`, `repeated_ask`, `first_page_just_sent` or
  `outsider_ack`. No model
  checked it: the question is on #1949 (questions for a model check).

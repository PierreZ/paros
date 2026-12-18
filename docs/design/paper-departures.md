# Departures from the papers

paros builds each protocol as its paper gives it (the root `AGENTS.md`, "Follow the papers").
This page lists each rule of the code on `main` that the paper does not give: a rule that
replaces a rule of the paper, or a rule where the paper says nothing. Each entry gives the
paper's text, the paros rule, the reason, and the TLA+ check that decides it (a check that
passes with the rule and a control that fails without it, `specs/tla/README.md`).

A PR that adds a departure adds its entry here, with its model. A PR that removes one removes
its entry. A knowledge card (`docs/knowledge/concepts/`) points to the entry and does not
repeat it. Numbers are never used again.

## Compartmentalized Paxos

The source is "Scaling Replicated State Machines with Compartmentalization" (Whittaker et al.,
2021; `docs/references/papers/scaling-rsm-compartmentalization/transcript.md`, here SRSM), and
the frankenpaxos code where the paper is silent (`docs/references/frankenpaxos/`). The paper has
one configuration, no disk fault and no compaction (§3.5 proves a static system), and
frankenpaxos never compacts or reconfigures a compartmentalized deployment. So every rule of
paros for a change of members, a disk fault or a compaction is paper-silent.

- **D1. The pair of a round follows the slot and the round.** SRSM §3.1: the leader "sends
  the Phase2a to a randomly selected proxy leader"; frankenpaxos also draws the column at
  random. paros: at its n-th round, a leader sends slot s to pair k = s + n, proxy
  `k % proxies` and column `(k / proxies) % cols` (`AcceptorConfig::column_of`, `proxy_of`).
  Why: the core has no random source, and each new round moves a stalled slot to the next
  pair, so the slot meets every pair. Check: `specs/tla/grid-recover/` (`live`, `live_three`,
  `live_wide` pass; the controls `live_counter`, frankenpaxos's counter, `live_lockstep` and
  `live_fixed` fail). Pierre chose "shift by round" on 2026-12-15. The rule does not avoid a
  pair it knows is dead: `known-limits.md` L30.
- **D2. A replica below the leader's chosen watermark learns from a peer.** Paper-silent.
  paros: a new round proposes nothing below the leader's chosen watermark, the leader ignores
  a `Recover` below it, and a replica that lost such a `Commit` learns the slot from another
  replica (`node/recover.rs`, `replica/catch_up.rs`). Why: the slots below the watermark are chosen, and a new round
  that proposes them again holds the lowest open slot on the same pair (`live_counter`).
  Check: `specs/tla/grid-recover/` (control `live_nopeer`).
- **D3. A proxy leader forgets rounds.** Paper-silent; frankenpaxos keeps a done round for
  ever. paros: a proxy forgets the rounds below the leader's chosen watermark, which each
  delegation and each beat of the leader carries, and the rounds of a ballot below a later
  one; it ignores a delegation below either (`proxy_leader.rs`). The leader beats its proxies,
  so that a proxy forgets the rounds of a leadership that ended. An acceptor ignores an
  `Accept` below its floor, and nobody sends an `Accept` again, so no round waits on it. Why:
  the memory of a proxy stays bounded. Forgetting only drops state, as a crash does. Check:
  `specs/tla/proxy-leader/` (`code`, `code_any`, `live_beat` pass; the controls
  `reopen_nogate`, a forgotten round opened again, and `live_stale`, a late beat that forgets a
  round of a later ballot, fail; `reach_forget` and `reach_beat` show that the rule runs).
- **D4. A delegation carries its configuration.** Paper-silent: the paper has one
  configuration. paros: on a Matchmaker Paxos deployment, the `Accept` that delegates a round
  carries `C_b`, and the proxy counts its quorum over that configuration, with no belief of
  its own. Check: `specs/tla/proxy-leader/` (`code` passes; the control `code_belief`, a proxy
  that keeps the configuration of its first delegation, fails).
- **D5. A read has a basis, a fence and a seal.** Paper-silent: SRSM §3.4 has one
  configuration. paros: a reader reads on the basis of a won leadership (its configuration and
  ballot); an acceptor's `PreReadAck` carries its read fence, and an answer whose fence is
  above the basis ends the round; a replica refuses a `Read` on a basis older than its own
  (`ReadRefused`) and names its basis. Two rows of a full-column grid never meet, so a Phase 1
  of ballot b takes one promise in each row of each older configuration of `H_b` (the seal,
  decision 31, `AcceptorConfig::has_phase1_seal`). Why: a read on an old configuration can
  miss a write of a new one. Check: `specs/tla/reads/` (`grid_full_seal`, `grid_full_seal_others` pass; the control
  `grid_full`, with no seal, fails) and `specs/tla/read-replica/` (`client_stale`,
  `client_grid` pass; the control `client_no_fence`, with no fence on the answers, fails).
- **D6. The vote watermark counts faulty votes and the floor.** SRSM §3.4: `w_i` "is the
  largest log entry it has voted in". paros: the watermark is the highest of the last vote,
  the last faulty vote (CTRL) and the slot below the compaction floor
  (`Acceptor::vote_watermark`). Why: a disk fault and a compaction are outside the paper; a
  faulty vote is a vote the acceptor cannot read, and the floor stands for the votes it
  dropped. Check: `specs/tla/truncation/` (`WatermarkCovers`).
- **D7. The acceptor floor follows the replicas.** Paper-silent: SRSM has no compaction. The
  rule comes from Matchmaker Paxos §3.5 scenario 3 and the `persistedWatermark` of
  frankenpaxos's matchmaker acceptor. paros: each learner reports a watermark that an fsync
  covers, the leader carries the `f + 1`-th highest report on its beats (the floor point), an
  acceptor drops its votes below it, a campaign asks Phase 1 from the acceptor floor, and a
  replica below the point heals from a peer replica or jumps to a peer's floor (`TrimmedTo`)
  (`node/watermark.rs`, `replica/report.rs`, `replica/catch_up/serve.rs`). Below its floor, an
  acceptor refuses a campaign, where frankenpaxos answers "already chosen". Check:
  `specs/tla/replica-watermark/`, `replica-watermark-ballots/` and `replica-watermark-live/`
  (the controls `live_top`, a campaign from the highest single report, and `report_before`, a
  report before the log is on disk, fail).
- **D8. A configuration names its f.** SRSM sizes each tier from f (§3.1: "≥ f+1 proxy
  leaders"), and so does paros, but it keeps one f in each configuration
  (`AcceptorConfig::try_with_failures`), shared with the matchmaker set (2f + 1). Why: the
  floor point (D7) and the tier sizes read it. No model of its own: `replica-watermark/` checks
  the floor point with `Keep = f + 1`.
- **D9. A batcher follows a hint to the leader.** SRSM §4.1 is silent on a change of leader;
  frankenpaxos's batcher asks the leaders who leads when a batch comes back. paros: a batcher
  of paros-journal follows the hint of the node that gave the batch back, and moves to the next
  node when a client sends again a request that the batcher sent to the node it believes leads
  (`paros-journal/src/task/batcher.rs`). Why: a hint costs no round trip, and a down leader
  gives no hint. A batch can then land twice; the client table runs each request once and
  answers each copy with the outcome of its first run. Check: `specs/tla/batcher/` (`batch`
  passes; the control `table_none`, with no client table, fails), and the judge `once` of
  journal-sim.

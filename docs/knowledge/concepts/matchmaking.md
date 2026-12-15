# Matchmaking and Phase 1 over every configuration

Group: Reconfiguration. Status: verified 2026-10-31.

When every round may use a different acceptor configuration, a candidate must know which
configurations earlier rounds used, so its Phase 1 can block them all. **Matchmakers** are a
registry of `ballot → configuration`. Before any `Prepare`, a candidate registers `(b, C_b)` at a
matchmaker quorum and gets back every configuration registered below `b`; their union above the
**maximum** GC watermark is `H_b`. Phase 1 then needs a promise quorum of **every** configuration
in `H_b`, and Phase 2 addresses `C_b` alone ([MMP §3.1–§3.2]).

## 1. Problem

Flexible Paxos needs every Phase-1 quorum of round `i` to meet the Phase-2 quorums of the rounds
below `i`. If those rounds used other acceptors, the candidate must reach them too, and it must
know who they were. A log-based answer (choose the next configuration at log index `i`) needs a
log and an `α` window ([MMP §6]). In Matchmaker Paxos, leaders "query the past and update the present" in
one round trip, only at a round change ([MMP §1]).

## 2. Model

- The Flexible Paxos model with a configuration `C = (A; P1; P2)` per round ([MMP §2.3]).
- `2f + 1` matchmakers, crash failures, durable registries. paros's matchmaker quorums are
  **majorities only** (root `AGENTS.md`).
- Each round is statically owned by one proposer, which picks one configuration for it, so
  matchmakers cannot disagree about a round's configuration ([MMP §3.2]).

## 3. Roles and state

| Role | State | Durable? |
|---|---|---|
| Matchmaker | the registry: one `(ballot, configuration, kind)` record per ballot, the GC watermark, the effective configuration (`MatchmakerHardState::effective`) | yes, before it replies |
| Candidate (`Matchmaking`) | the complete answers so far, the union of their histories, the maximum watermark, the effective configuration they hold | no |
| Candidate (`Election`) | the promise tally over `H_b`, after matchmaking closes | no |

A candidate holds exactly one of `Matchmaking` and `Election`; `assert_invariants` says so.

## 4. Normal flow

1. A candidate at ballot `b` picks `C_b` (its belief, or the reconfiguration it was asked to make).
2. It sends `MatchA(b, C_b)` to every matchmaker of the current generation.
3. A matchmaker that holds nothing at `b` or above records `(b, C_b)` durably and answers its
   history below `b` ([MMP §3.2]) and its watermark ([MMP §3.4]); paros pages a long history.
4. A matchmaker quorum of **complete** answers closes the phase (`Matchmaking::quorum_held`).
   `H_b` = every distinct configuration registered at or above the maximum watermark
   (`Matchmaking::prior`).
5. Phase 1: `Prepare` goes to `C_b` and every configuration in `H_b`; the election needs a
   Phase-1 quorum of **each** of them, never a quorum of their union.
6. Phase 2 addresses `C_b` alone.

```mermaid
sequenceDiagram
    participant C as Candidate (ballot b, C_b)
    participant M as Matchmakers (a quorum)
    participant O as C_old acceptors
    participant N as C_b acceptors
    C->>M: MatchA(b, C_b)
    M->>C: MatchB(history below b: {C_old}, watermark w)
    Note over C: H_b = {C_old} (registered at or above max w)
    C->>O: Prepare(b)
    C->>N: Prepare(b)
    O->>C: Promise quorum of C_old
    N->>C: Promise quorum of C_b
    Note over C: leader at b; Phase 2 to C_b only
```

## 5. Recovery flow

- **A refusal.** A matchmaker that holds a ballot at or above `b` refuses and names its highest
  ballot. The refusal counts as no answer: the paper's matchmaker ignores a stale `MatchA`, and
  the proposer waits for f + 1 `MatchB` (Matchmaker Paxos §3.2, Algorithm 1). The campaign ends
  only once the matchmakers that did not refuse cannot make a quorum, and the next one opens
  above the refuser's highest round (#1677 (wait for f + 1 MatchB)).
- **A slow matchmaker.** A slow phase is re-asked on each election timeout and never abandoned by
  the clock (root `AGENTS.md`).
- **A stale belief.** If the histories name a reconfiguration to another configuration, the
  ordinary campaign is abandoned, adopts it and campaigns again (`MatchStep::StaleConfiguration`;
  reconfiguration card).
- **A matchmaker restart.** It recovers every durable registration; an un-synced registration does
  not survive, and so was never answered.

## 6. Why it is safe

[MMP §3.3] proves: if a proposer proposes `v` in round `i`, no other value is or will be chosen in
any round below `i`. For a round `j < i` either `H_i` contains `C_j`, and Phase 1 holds a quorum of
`C_j` that meets every Phase-2 quorum of `C_j`; or it does not, and then the matchmaker quorum that
answered never processed round `j` and never will, so round `j` cannot register, cannot send a
`Prepare`, and cannot choose anything.

Two facts paros asserts make this hold:

- **Under-reporting is impossible.** Every earlier ballot registered at a matchmaker quorum before
  its first `Prepare`, and two matchmaker quorums intersect (the `matchmaking.rs` module doc).
  Over-reporting only costs Phase 1 a few extra promises.
- **Filter by the maximum watermark, once.** The union is filtered once, at closure, by the
  maximum reported watermark, never per reply and never by the minimum (`matchmaking.rs`). A
  configuration below that watermark was collected safely ([configuration GC](configuration-gc.md)).

## 7. Liveness

- Matchmaking runs only at a round change. A stable leader does not matchmake ([MMP §4.3]).
- `H_b` almost always holds one configuration, the previous one ([MMP §4.5]).
- A campaign needs a matchmaker quorum up, plus a Phase-1 quorum of every configuration in `H_b`.

## 8. Costs

- One extra round trip per leader change, before Phase 1.
- Phase 1 reaches every configuration in `H_b`; GC keeps `H_b` small.
- [MMP §7.2]: the matchmaking phase adds negligible latency to a leader change.

## 9. In paros

| What | Where |
|---|---|
| The phase's tally | `paros-consensus/src/matchmaking.rs`: `Matchmaking`, `quorum_held`, `prior`, `stale_belief`, `effective`, `fold` |
| The wiring | `paros-consensus/src/node/matchmaking.rs`; `ColocatedNode::step_matchmaker`; `paros-consensus/src/node/election.rs`: `start_phase1` |
| The registry | `paros-consensus/src/matchmaker.rs`, `matchmaker/state.rs`: `Matchmaker`, `MatchmakerHardState` |
| The driver | `paros-roles/src/matchmaker.rs`: `run_matchmaker` |
| The analysis | `docs/analysis/consensus/matchmaker-interaction-verification.md` |
| The TLA+ model | `specs/tla/matchmaker/` (#1200): the phase, `H_b` above the maximum watermark, Phase 1 over every configuration, each rule with a control |

The rows that name `paros-roles` point to code at the git tag `v0.2.0-alpha.1`: those crates were removed on 2026-11-19, and [`docs/archive/v0.2.0-alpha.1/`](../../archive/v0.2.0-alpha.1/README.md) has one recap per crate. The journal is designed again on the core with segments; the journal v1 of design A is at the git tag `journal-design-a`.

**Judges today:**

- The model `specs/tla/matchmaker/` and the trace specs `MatchmakerTrace.tla` and
  `MatchmakerGridTrace.tla` (`specs/tla/node/`).
- `consensus-sim`'s flavor `Flavor::matchmakers`; `ONE_VALUE` binds each ballot to the
  configuration the matchmakers registered for it (`oracle/ledger.rs`, `Ledger`).
- The many core probes of `node/matchmaking.rs` and `matchmaker.rs`, all reached in CI.

**Sim gates of the removed `paros-sim`** (at the tag `v0.2.0-alpha.1`, [recap](../../archive/v0.2.0-alpha.1/paros-sim.md); the paths below are in that crate). They judged the old service and are kept as history (paths: `paros-sim/src/audit.rs` and `audit/`):

- `"matchmaking: no Prepare leaves before a matchmaker quorum registered its ballot"` (`audit.rs`).
- `"matchmaking: the watermark used is the maximum reported"`, `"matchmaking: the prior set is the
  union of every registering reply above the watermark"`, `"matchmaker: two matchmakers never
  register one ballot with different configurations"` (`audit/matchmaker.rs`).
- `"reconfiguration: no Accept leaves before every prior configuration promised a quorum"`
  (`audit/state.rs`).
- `"matchmaker: a run deploys matchmakers"` and `"matchmaker: a run deploys no matchmakers"`: the
  swarm draws both, so one campaign proves both modes.

**Divergences from the sources:**

- [MMP §3.6] "Phase 1 bypassing" and [MMP §4.4] stall avoidance are not implemented: a leader
  stops issuing commands during a reconfiguration (reconfiguration card; known limit L19 of
  `docs/architecture/12-known-limits-v1.md`).
- **A node never takes a configuration that the matchmakers refuse for a retired node** (#1692
  (no leader after a check of a named node)). [MMP §3.2] has no retirement record, so a
  proposer takes the configuration it chose. In paros a matchmaker that holds a node retired
  refuses each registration that names it (`MatchRefusal::Retired`). A node records which
  matchmaker refused for which node (`RetiredHeard`), and a probe answer names the same for
  the nodes of the prober's belief, of the effective configuration and of the highest
  registration (`MatchOutcome::Probed::retired`), so that a node outside its belief, which
  never campaigns on it, learns too. When those matchmakers leave a
  configuration with no quorum, the node does not adopt it: a probe drops it from its answer
  (`screen_retired`), and a campaign skips it when it reads the effective configuration
  (`Matchmaking::skipping`). The rule only changes which configuration a node takes for its
  own ballot: the skipped registration stays in `H_b`,
  so Phase 1 still asks a quorum of it. The model is `specs/tla/retire-takeover/`
  ([Configuration GC and retirement](configuration-gc.md)).
- One matchmaker serves one journal (#1430 (tenant catalog in the cell), 2026-11-26): its state
  is one registry, and no matchmaking message names a journal. A host that serves many journals
  runs one `Matchmaker` for each and routes by key, above the core. The paper has one
  replicated state machine, so this is the paper's shape.
- **An abandoned registration needs no Phase-1 quorum** (decided on 2026-11-14, PR #1064
  (gone-node gap)). [MMP §3.2] asks a Phase-1 quorum of every configuration in `H_b`. paros
  drops a configuration from `H_b` when every registration that names it lies strictly between
  the GC watermark and `b`, and the owner of each such ballot `j` promised `b` with an **owner
  testimony** (`Promise::won`) below `j`: the owner never won Phase 1 at `j`, so it sent no
  `Accept` there, and, having promised `b`, it never will (a node wins only at its own
  promise). Such a ballot holds no vote, so the configuration has nothing Phase 1 must find. A
  campaign that sent its `Prepare`s and lost counts too: a node that restarts with a stale
  stored configuration whose members are gone registers it and loses, and a later candidate
  skips it (journal-sim `wipe` 13968478716021152790, 2026-12-15). The candidate asks each
  such owner for a promise, a member of `H_b` or not: an owner outside every configuration of
  `H_b` testifies only when it is asked (journal-sim `tornwrite` 18125312873573529517). This is the idea of
  Vertical Paxos II (a ballot that never became active does not count) without a master. It
  closes the liveness gap where a stale belief of a live node names a configuration that lost
  its Phase-1 quorum to crashes. The testimony is durable (`WriteOp::Phase2Opened`, written in
  the batch of the win, before its first `Accept`), so a restart never lowers it. The model is
  `specs/tla/abandoned-ballot` (`Skip = "phase2"`), and the node model's `Gone = "won"`. Sim gate:
  `"phase1: a candidate drops a configuration only abandoned ballots registered"`. The
  candidate must hear every owner, so a history page keeps each owner's lowest registration of
  each configuration (`history_page` in `matchmaker.rs`; the checks `page`, `page_owners` and
  `page_newest` of the model); the trace checks of consensus-sim judge each skip of a walk
  against the node model.
- **Plain Multi-Paxos never matchmakes.** A deployment with no matchmakers goes from the ballot
  bump straight to `Prepare`; `H_b` is implicitly `{C}` (the `node/matchmaking.rs` module doc).

## 10. Pitfalls

- **`quorum(union)`.** A promise quorum of the union of the configurations is not a quorum of
  each: it can miss every member of one old configuration. Phase 1 asks each configuration's own
  predicate.
- **An incomplete answer.** A paged history counts toward the quorum only when complete;
  "an incomplete answer never counts toward the quorum".
- **Two candidates adopting each other's beliefs.** "Adopt the newest registration" made two
  candidates flip-flop for ever. Only reconfiguration records decide the configuration in force
  (reconfiguration card).

## 11. Relatives

- [Election, P2c merge and gap fill](election.md): the Phase 1 that follows.
- [Reconfiguration as a round change](reconfiguration.md): how `C_b` changes.
- [Configuration GC and retirement](configuration-gc.md): how `H_b` stays small.
- [Matchmaker generations and handover](matchmaker-generations.md): how the matchmakers change.
- [Grid quorums](grid-quorums.md): a quorum system where Phase-1 and Phase-2 quorums differ.

## 12. Sources

- [MMP] Whittaker et al., *Matchmaker Paxos: A Reconfigurable Consensus Protocol*:
  `docs/references/papers/matchmaker-paxos/transcript.md` §1, §2.3, §3.1–§3.3, §3.6, §4.3–§4.5,
  §6, §7.2.
- frankenpaxos: `docs/references/frankenpaxos/05-matchmaker-reconfiguration.md` §2 (a per-round
  registry), §3 (prior-quorum intersection).

[MMP]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §1]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §2.3]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §3.1–§3.2]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §3.2]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §3.3]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §3.4]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §3.6]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §4.3]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §4.4]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §4.5]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §6]: ../../references/papers/matchmaker-paxos/transcript.md
[MMP §7.2]: ../../references/papers/matchmaker-paxos/transcript.md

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
  **majorities only** (`docs/design/consensus-rules.md`).
- Each round is statically owned by one proposer, which picks one configuration for it, so
  matchmakers cannot disagree about a round's configuration ([MMP §3.2]).

## 3. Roles and state

| Role | State | Durable? |
|---|---|---|
| Matchmaker | the registry: one `(ballot, configuration, kind)` record per ballot, the GC watermark, the retired nodes | yes, before it replies |
| Candidate (`Matchmaking`) | the complete answers so far, the union of their histories, the maximum watermark | no |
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
  the clock (`docs/design/consensus-rules.md`).
- **A stale belief.** The campaign goes on: any configuration is safe, because Phase 1 covers
  every configuration of `H_b` [MMP §3.3], and the configuration of a round comes from outside
  [MMP §4.2]. The owner orders the configuration in force (#1779 (remove the membership probe);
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
| The phase's tally | `paros-consensus/src/matchmaking.rs`: `Matchmaking`, `quorum_held`, `prior`, `fold` |
| The wiring | `paros-consensus/src/node/matchmaking.rs`; `ColocatedNode::step_matchmaker`; `paros-consensus/src/node/election.rs`: `start_phase1` |
| The registry | `paros-consensus/src/matchmaker.rs`, `matchmaker/state.rs`: `Matchmaker`, `MatchmakerHardState` |
| The driver | `paros-roles/src/matchmaker.rs`: `run_matchmaker` |
| The analysis | `docs/analysis/consensus/matchmaker-interaction-verification.md` |
| The TLA+ model | `specs/tla/matchmaker/` (#1200): the phase, `H_b` above the maximum watermark, Phase 1 over every configuration, each rule with a control |

**Judges today:**

- The model `specs/tla/matchmaker/` and the trace specs `MatchmakerTrace.tla` and
  `MatchmakerGridTrace.tla` (`specs/tla/node/`).
- `consensus-sim`'s flavor `Flavor::matchmakers`; `ONE_VALUE` binds each ballot to the
  configuration the matchmakers registered for it (`oracle/ledger.rs`, `Ledger`).
- The many core probes of `node/matchmaking.rs` and `matchmaker.rs`, all reached in CI.

**Divergences from the sources:**

- [MMP §3.6] "Phase 1 bypassing": a leader that moves to the next step of its ballot runs no
  Phase 1 on the new configuration, but it seals each old configuration with a fence `Prepare`
  and holds its decisions until the seal holds, for the quorum reads (reconfiguration card).
- **A node never takes a configuration that the matchmakers refuse for a retired node** (#1692
  (no leader after a check of a named node)). [MMP §3.2] has no retirement record, so a
  proposer takes the configuration it chose. In paros a matchmaker that holds a node retired
  refuses each registration that names it (`MatchRefusal::Retired`). A node records which
  matchmaker refused for which node (`RetiredHeard`). The refusal also names the newest
  registration the matchmaker keeps that names no node it holds retired; once no matchmaker
  quorum can take the node's campaign configuration, the node stores that configuration for
  its next campaign, since its own can never register again (a choice of configuration that MMP leaves free: `Belief` of `specs/tla/owner-config`). Sim gate:
  `"matchmaking: a refusal naming a retired node stores the configuration a matchmaker keeps"`.
  The rule only changes which configuration a node takes for its own ballot: the dead
  registration stays in `H_b`, so Phase 1 still asks a quorum of it. The model is `specs/tla/retire-takeover/`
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
- **A belief that every GC floor passed is refused** (Pierre, 2026-12-15; a departure from
  [MMP §3.2], which registers any ballot above the watermark). A node campaigns with the
  configuration it stores [MMP §4.2]; a configuration it heard is bound to the ballot of the
  leadership that ran it, and an owner's order is bound to none (`Bound` in
  `contract/write.rs`). A matchmaker refuses a belief bound below its GC floor whose
  configuration it keeps no registration of (`MatchRefusal::Released`), and names the newest
  registration it keeps; the node stores that configuration for its next campaign. The GC of
  [MMP §3.4] lets the acceptors below the floor shut down, and a fault may take them, so a
  registration of their configuration above the floor would put a configuration with no live
  quorum in every later `H_b`. The model is `specs/tla/owner-config` (`Stale = "refuse"`, control
  `stale_none`). Sim gate: `"matchmaker: a belief bound below the gc floor is refused"` and
  `"matchmaking: a released belief stores the configuration a matchmaker keeps"`.
- **Plain Multi-Paxos never matchmakes.** A deployment with no matchmakers goes from the ballot
  bump straight to `Prepare`; `H_b` is implicitly `{C}` (the `node/matchmaking.rs` module doc).

The departures from Matchmaker Paxos that this card touches are entries of
[`paper-departures.md`](../../design/paper-departures.md): M4 (a stored configuration that every GC
floor passed is refused) and M5 (configurations that only abandoned ballots registered are dropped).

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

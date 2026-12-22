# paros-consensus

The sans-IO Paxos roles and `ColocatedNode`, the node that wires them: `step`/`tick` in, one
`Ready` out, `advance()`; no I/O, clock, RNG or deps. Bottom of the stack (`paros-consensus` ←
`paros`; `paros-journal`, the examples, the model checkers, `consensus-sim` and `paros-wasm`
drive it). The doctrine below is the one copy; the root `AGENTS.md` only sums it up. The rules
that span many modules (matchmaking, GC, retirement, generations) are in
`docs/design/consensus-rules.md`; each rule that Compartmentalized Paxos does not give
is in `docs/design/paper-departures.md`.

## Doctrine

- **Sans-IO core, driver outside** (etcd-raft's `RawNode`/`Node` split). `ColocatedNode` is a
  pure synchronous state machine: `step`/`tick` in, one `Ready` out, `advance()`; no I/O,
  clock, RNG or runtime. `ready(&mut self) -> Ready<'_>` holds the unique borrow, so a second
  `ready()` before `advance()` is a compile error. Persist before send: the order is
  documented on `Ready` and `HardState`.
- **One file per role; a deployment is wiring.** `ColocatedNode` holds timers, messages and
  the persist-before-send batch, and no protocol tally of its own.
- **No knowledge by colocation.** A component does not learn a fact because the current
  deployment puts it beside another: the proposer builds no message, the acceptor never reads
  the chosen prefix, the replica never sees a ballot tally. The caller hands each the data it
  needs.
- **Every quorum question crosses `membership/`.** The predicates are phase-split
  (`has_phase1_quorum`, `has_phase2_quorum`), and no tally compares a count against a
  threshold. A new quorum system is a `QuorumSystem` variant. Policies are types, never flags.
- **Plain Multi-Paxos is the `None` arm.** Multi-Paxos with a fixed membership read from
  storage is a permanent shape of the crate, never a cargo feature. No matchmaker message,
  `HardState` field or round trip enters the plain path, and a reconfiguration request on a
  deployment with no matchmakers is refused. Grids, matchmakers, proxies and replicas are
  configuration data.
- **A library for everyone.** The crate stays usable alone for plain Multi-Paxos,
  single-decree Paxos and every flavor it builds. It knows no tenant, cell or service: a
  `Config` names one `JournalId`. A paros need comes from composition or an optional
  behaviour, with the plain arm unchanged.
- **No dependency.** With no feature on, the crate depends on nothing. Its features
  (`serde`, `tracing`, `assertions`) only observe (`scripts/check-core-deps.sh`).
- **Never buggified.** No RNG, knob or conditional compilation. A rare but valid decision is
  a method with an honest contract (`step_down`, `campaign`) that a caller perturbs.
- **Hard `assert!` only**, on in release, never `debug_assert!`. Assert preconditions,
  postconditions and invariants; pair them (where data is written and where it is read back);
  assert the negative space; assert relations between constants at compile time
  (`const _: () = assert!(..)`); split compound conditions. An assertion must be able to fail.
  Never assert on what a correct peer (late, duplicated, restarted) or a client can send:
  answer it with a result and bound each size. A message that breaks a Paxos rule (two
  commands at one slot and ballot) is a detected safety violation and keeps its assertion,
  with a comment that names the rule. Reference: TigerBeetle's `TIGER_STYLE.md`.
- **Probes only observe.** A rare branch that a test or a walk must reach is a
  `probe!(reachable, "..")` or `probe!(sometimes, cond, "..")`. A probe is not an invariant.
- **Spans are for humans.** `#[cfg_attr(feature = "tracing", tracing::instrument(..))]` with
  `skip_all` and a few cheap `fields`; entry points at `debug`, per message and per tick at
  `trace`; no `ret` or `err`.

## Layers

The modules make three layers that point down only (#730 (paros-consensus rework)):
**foundations** ← **roles** ← **deployments**.

- **Foundations**: `probe`, `types`, `membership`, `journal`, `contract`, `retained`. A
  foundation uses only foundations.
- **Roles**: `acceptor`, `proposer`, `replica`, `belief`, `quorum_read`, `reader`, `batcher`, `collector`,
  `decree`, `matchmaking`, `matchmaker`. A role uses foundations and roles, never a deployment.
- **Deployments**: `node`, `proxy_leader`, `replica_node`. A deployment wires roles and owns
  one `Ready`. It never uses another deployment.

`scripts/check-core-layers.sh` fails on a `crate::<module>` path that reaches up a layer (CI
`checks` job). It maps each re-export of the crate root (`crate::ColocatedNode`) to its module,
and fails on the two forms that hide a module: a grouped `use crate::{..}` and
`super::super::`. So the modules write each upward-looking import as `crate::<module>::..`. Its
`--self-test` runs it on `scripts/fixtures/core-layers/` (a good tree, and one bad tree per
form); CI runs both. Test code (`tests.rs`, `tests/`, `models/`, `test_support.rs`) is exempt. A new module
gets its layer in that script.

## Map

Foundations:

- `probe.rs` → `probe!(reachable, "..")` / `probe!(sometimes, cond, "..")` → coverage probes
  (#317) behind `assertions` (first in `lib.rs`: a textual-scope macro).
- `types.rs` → the Paxos scalars: `NodeId`, `Slot`, `Ballot`, `Value` (its bytes are shared, `Arc<[u8]>`: a clone costs a count), `Fingerprint`, `Weigh` (the bytes a value holds: the unit of `Acceptor::retained_bytes`, which a driver reads through `ColocatedNode::retained_bytes` and `ReplicaNode::retained_bytes` to bound the memory of the retained log, #1153 (retained log memory)), and `fnv1a` with `FNV_OFFSET`, the one FNV-1a step every fingerprint and trace digest folds with.
- `membership/` (`quorum_system.rs`, `acceptor_config.rs`, `ids.rs`, `matchmaker_set.rs`, `shape_error.rs`) → `ShapeError` (why a membership from the wire or an operator is refused), `AcceptorConfig` (it names no cell and no zone: those are the upper stack's, #1264 (remove the cell); the zones left on 2026-12-02, [`docs/architecture/05-failure-model-and-zones.md` at 7c5f3ab](https://github.com/PierreZ/paros/blob/7c5f3ab/docs/architecture/05-failure-model-and-zones.md) §5), `MatchmakerSet`, `QuorumSystem::{Majority, Grid}` → the one quorum boundary, incl. column/row addressing; `Grid { rows, cols }` is the full-column grid of Compartmentalized Paxos §3.2 (`QuorumSystem::grid`, the only grid, #1662 (keep only the full-column grid)): a whole column decides, a whole row elects and is a read quorum, and the column and the proxy leader of a slot follow `slot + round` (`AcceptorConfig::column_of`, `proxy_of`, #1787 (grid and recover)); `admits` refuses a grid below 2 x 2.
- `journal.rs` + `journal/` → what the log carries, judged at apply (not Paxos):
  - `ids.rs` → `JournalId` (the core knows no tenant, #1402), `LeaderUuid`, `Seq`, `ClientId` (`UNSET` = a request of no client), `RequestId`, `ClientAddress` (where a client listens for its reply: bytes the driver gives a meaning).
  - `command.rs` → `Command` (`Batch(Vec<Request>)` or the gap-fill `Noop`, Compartmentalized Paxos §3.5), `Request` (client, request id, reply address, `Op`), `Op` (`Write(Entry)` or `Control`), `Control` (`SetLeader`, `Truncate`), `Entry`, `command_fingerprint`.
  - `state.rs` → `JournalState` (leader uuid, hidden term, positions, the client table), `JournalView` (what a client sees: no term), `Outcome` → the journal-control state machine; `apply` runs each request of a batch alone: the client table first (an older request id is `Stale`, the last one a `Repeat` of its outcome, frankenpaxos `Replica`), then it judges `Write`/`SetLeader`/`Truncate` (#204, #241); `Write` and `Truncate` share the writer fence `is_current` (#228). `WriterMode` (`Single`, `Multi`, in `Config.writer_mode`) is judged at apply: a call of the other mode is `Outcome::WrongMode`; a multi-writer `Write` is unfenced and takes `next_seq`.
- `contract.rs` + `contract/` → what a driver must honor: persist before send. `contract/reply.rs` → `Reply`, `ResultBatch` (the results of one slot, from its answering replica to an unbatcher).
  - `message.rs` → `Message`, `Audience`, `Party`.
  - `write.rs` → `WriteOp`, `AcceptorWrite`, `MustSync`.
  - `storage.rs` → `Storage`, the read-only recovery port.
  - `mem_storage.rs` → `MemStorage`: the in-memory `Storage` a driver writes with `apply` (tests, examples); `rot` damages a vote into a faulty entry and `rot_learned` a learned record; a later write at its slot heals either.
  - `hard_state.rs` → `HardState` (two scalars, `#[non_exhaustive]`); `config.rs` → `Config` (`proxy_count`, `replica_count`, `unbatcher_count`).
  - `feedback.rs` → `NodeFeedback`, `LeaderFeedback`, `ProxyFeedback`, `MatchmakerFeedback` → what `ColocatedNode`, `ProxyLeader` and `Matchmaker` report about themselves as plain data, through their `feedback()` (#1564 (journal controller, version 1)): only the fields that a rule of the journal controller (the crate `paros-controller`) reads; a count no rule reads stays in `counters()`. Not part of a `Ready`; reading it changes nothing.
  - `limits.rs` → `Limits` (the page sizes, and the byte budget of a Promise or catch-up page `page_bytes`), the ceilings (`RECOVERY_BATCH`, `PROMISE_BATCH`, `APPLY_BATCH`, `REGISTRY_PAGE`, `CATCHUP_BATCH`, `TABLE_PAGE`: the most rows of the client table one `TrimmedTo` carries), the read window `READ_TTL_TICKS` (a fixed 20 ticks: a reader drops a read and a replica drops a held read older than that) and `READ_BATCH` (the most reads one `Read` carries).
- `retained.rs` → `RetainedWindow` → a map with a floor under it.

Roles (pure tallies, no deployment knowledge):

- `acceptor.rs` → `Acceptor` → the durable promise, accepted records, acceptor floor, CTRL faulty set; emits its own writes.
- `acceptor/retention.rs` → `Acceptor::raise_floor` → the op that moves the acceptor's floor (`WriteOp::AcceptorFloor`; a concern, not a role). A node raises it to the floor point that a leader's beat carries (`node/watermark.rs`: the (f+1)-th highest durable watermark the learners report on beat answers, `WriteOp::Report`) and to the acceptor floor that a peer's `Nack` carries (`on_nack`: a refused candidate asks again from a higher point, `AskAgain` of [`specs/tla/replica-watermark/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/replica-watermark/), `TaughtFloor` of [`specs/tla/node/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/)); nothing else raises it. A compaction or a trim-point jump moves the learned floor of one learner, so the acceptor floor can be below the learned floor, and a leader does no work below the higher of the two (`ColocatedNode::settled_floor`). The TLA+ model of the floor, with the floor guard of `on_prepare` and the trim-point jump of `node/catch_up.rs`, is [`specs/tla/truncation/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/truncation/) (#1017 (truncation model)); the floor as a fold of the journal (`Replica::compaction_target`) is in it too (#1216 (truncation model, part 2)); the acceptor floor on the replicas' watermark is [`specs/tla/replica-watermark/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/replica-watermark/) (#1786).
- `proposer.rs` → `Proposer` → the leader-side tallies; embeds the next five. Its two Phase-1 rules are public functions, so a Phase-1 tally outside the core applies them: `merge_report` (the P2c merge) and `qualifying_answers` / `slot_decidable` (the CTRL tri-state tally). Its paging half, `PromiseTally` (the ballot, the first slot, a cursor for each sender mid-suffix and the senders that answered completely; `accepts`, `close_page`, `answered`, `cursor`), is public too, so that such a tally pages its promises by the same rule.
- `proposer/election.rs` → Phase 1 → per-configuration completion, the P2c merge.
- `proposer/probe.rs` → the CTRL repair probe (Stage 8) for slots a won election could not decide. The tri-state tally (`slot_decidable`) and the probe have their TLA+ model in [`specs/tla/truncation/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/truncation/) (#1216 (truncation model, part 2)).
- `proposer/recovery.rs` → `Recovery` → the bounded recovery a won Phase 1 drains.
- `proposer/rounds.rs` → `proposer::Rounds`, `Custody` → the one Phase-2 tally (#142); a proxy runs it alone.
- `proposer/authority.rs` → `proposer::Authority` → the leadership fence, the `CheckQuorum` window, and the windows in a row each member missed (`missed`, observe-only, #1564 (journal controller, version 1)).
- `replica.rs` → `Replica`, `LogRead`, `LogPage`, `ChosenLog` → chosen prefix, apply walk, journal fold (`journal`, `outcomes_at`, `accepted_at`, `fold_hole`, `chosen_gap`, `covers`). The replica holds the set of chosen slots, never their commands: it reads each chosen command through the `ChosenLog` port from the learned log (`replica/learned.rs`, `LearnedLog`) that a node and a `ReplicaNode` each keep apart from any votes (Compartmentalized Paxos §3.3, #1791 (C5 code)); a learn writes no vote, and the GC fence counts the acceptor floors of a Phase-2 quorum of `C_b` (`node/gc.rs`, Matchmaker Paxos §3.5 scenario 3). `replica/report.rs` → `Reports`, the leader's highest report of each learner and the floor point; `replica/catch_up/serve.rs` → `serve`, the page or the trim point that a node and a `ReplicaNode` each answer a `CatchUpRequest` with. The deployment writes the record before `Replica::learn`, which asserts it. `replica/catch_up.rs` → `CatchUp`, the learner's open pull: a `TrimmedTo` is taken only as the answer to an open request below its point, and the pages of the client table of one point are gathered in cursor order (`take_page`: a duplicate or a lower point is ignored, a higher point starts again); a node and a replica each hold one. `ColocatedNode::chosen_at` / `chosen_commands` and the same on `ReplicaNode` read it for a driver or an oracle.
- `belief.rs` → `Belief`, `Judgement` → the configuration a deployment believes in force, its ballot and the read basis (#1101 (one Belief role)): the follower rule (`judge`, `learn`: matchmakers, a strictly newer ballot, a configuration drawn from the pool), `bind` for a reason the deployment owns, and the read basis (`learn_read_basis`, `read_basis`). `ColocatedNode` and `ReplicaNode` each hold one (a `ProxyLeader` keeps none) and call `Belief::assert_invariants` in their own.
- `quorum_read.rs` → `QuorumRead`, `QuorumReads`, `PreReadFold`, `ReadBasis`, `HeldReads`, `ReadState` → the two halves of a leaderless read (SRSM §3.4): the tally of a round of `PreRead`s at a client reader (`open` on a row, `fold`: an answer whose fence is above the basis supersedes the round, `take_whole`: the index is the maximum watermark raised to the basis's fence), the reads a replica holds until it executed their index (`HeldReads`, the reads served this batch), and the won leadership's configuration and fence a round is judged over (#260). `ColocatedNode` and `ReplicaNode` each hold a `HeldReads`.
- `reader.rs` → `Reader` → the client reader (#1790), named by a `ReaderId` of its own (`membership/ids.rs`; `Party::Reader`, `Audience::Reader`: a node and a replica answer the reader's name, and the driver resolves it to the client's address): lanes per replica and row, one round of `PreRead`s per flush (read batching, §4.1), the `Read` sent to the replica, the basis asked of a replica or taught by its `ReadRefused`, sequential and eventual reads (`read_at_least`), the read window.
- `batcher.rs` → `Batcher`, `BatchLimits`, `Batch`, `Unbatcher` → the batcher's pure lanes (#145 (batchers)): one lane of requests per journal, flushed at `flush_requests`, before it would pass the limits, or at a tick; an over-limit request goes alone; a batch a non-leader refused is held (`not_leader`) and goes to a new leader (`leader_changed`, frankenpaxos); `Unbatcher::scatter` turns a replica's `ResultBatch` into one `Reply` per client.
- `collector.rs` → `Collector`, `GcStep` → the leader-side GC tally (#123): chosen-index reports, matchmaker acks, the effective floor. Its rule across a reconfiguration onto empty stores (`covered`: a Phase-2 quorum of `C_b` at or past the fence) has its TLA+ model in [`specs/tla/truncation-reconfig/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/truncation-reconfig/) (#1218 (truncation model, part 3)).
- `decree.rs` → `Decree<Id, V>`, `DecreePromise`, `AcceptFold`, `DECREE_SLOT` → single-decree Paxos over the shared `Proposer` and `Acceptor` at slot zero: the matchmaker handover's successor decree (`SuccessorDecree`), and any one-shot decision a caller above the core runs. Its TLA+ model is [`specs/tla/decree/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/decree/) (#1186 (rework 1.15)).
- `matchmaking.rs` → `Matchmaking` → the candidate's matchmaking phase; `matchmaking/retire_check.rs` → `RetireCheck` → the tally of every matchmaker of one generation for a retirement check (#1002 (retire fence gaps)); a retirement is final, and a removed node id is never booked again.
- `matchmaker.rs` → `Matchmaker` → the registry and its generations (re-exports the submodules below); a history page (`history_page`) leaves out a belief a later registration repeats (#570 (election duel outlasts the recovery tail)), but keeps each owner's lowest registration of each configuration (PR #1064 (gone-node gap)).
- `matchmaker/{generation,reconfigurer}.rs` → the generation machine, `MatchmakerReconfigurer` (the owner's handover, #1766: no disk, a run id in each decree ballot, a `Stop` with no target, the first write closed at a majority and the bootstrap sent again until every member serves); a `Stop` reports the one registry whole, and a `Bootstrap` carries the one rebuilt registry (a matchmaker serves one journal, #1430 (tenant catalog in the cell)). A store with no identity mark refuses every bootstrap.
- `matchmaker/{message,state,storage}.rs` → wire contract (no message names a journal: one matchmaker state is one journal; `ToMatchmaker` is all that reaches a matchmaker, its one entry point `Matchmaker::step`, and `FromMatchmaker` all that it answers, from `MatchmakerReady::replies` with the node each answer goes to), durable state (`MatchmakerHardState::journal` holds its `JournalScalars`), `RegistryStorage` + `MemRegistry` (the reference registry); `matchmaker/ready.rs` → `MatchmakerWriteOp` + `MatchmakerReady`.

Deployments (each wires roles and owns one `Ready`):

- `node.rs` → `ColocatedNode`, `Delegation` → the protocol entry points (`new`, `step`, `tick`, `propose*`, `repair_record`, `ready`). Its plain Multi-Paxos path (Phase 1 recovery, the allocator frontier, the `Noop` gap fill, commit and catch-up, restarts, the majority and the grid) has its TLA+ model in [`specs/tla/multi-paxos/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/multi-paxos/) (#1185 (rework 1.14)).
- `node/ready.rs` → `Ready<'a>` (second `ready()` before `advance()` is a compile error) and `Flight` (#1100): an async driver calls `Ready::release` to keep the batch's token across its fsync, and gives it back with `ColocatedNode::durable`; until then `step`, `tick` and `ready` panic.
- `node/watermark.rs` → the learners' watermark reports and the floor point: `report_watermark` (a synced `WriteOp::Report` on a beat answer), `hear_report` / `on_chosen_watermark`, `floor_point` (the count is `AcceptorConfig::floor_point`), `raise_acceptor_floor` and `hear_floor_point` (a beat's `floor`).
- `node/recover.rs` → recovery by a new round (frankenpaxos's `Recover`): a log that stalls for an election timeout at one first unchosen slot makes a leader open a new round and a follower send `Message::Recover`; a leader ignores a `Recover` below its first unchosen slot or its acceptor floor ([`specs/tla/grid-recover/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/grid-recover/)), and neither a `Recover` nor its own stall opens a new round at a slot its repair probe holds (the probe decides it, or the repair timeout resigns the leader); a log that stalls below its acceptor floor broadcasts its `CatchUpRequest` to every node and replica, since no round recovers a slot whose votes are gone.
- `node/policy.rs` → the driver-policy methods (`step_down`, `campaign`, `campaign_above`, `advance_recovery`, `set_election_timeout`, `extend_pool`).
- `node/view.rs` → the read-only accessors (`config`, `limits`, `pool`, `acceptors`, `read_basis`, `hard_state`, `role`, `leader`, `read_log`, …).
- `node/counters.rs` → the private `Counters`, `RepairCounters`, `MembershipCounters` and the `NodeCounters` snapshot (`ColocatedNode::counters`).
- `node/{election,phase2,learn,replication,catch_up}.rs` → campaign (a paging campaign re-sends its `Prepare` to the peers that answered on every tick, #428 (paging livelock), asked from one past the highest slot the tally merged (`Election::keep_alive_from`), so an answered peer re-affirms with an empty page, never its whole suffix again), Phase-2 open/delegate/decide (`record_own_round`), learner, catch-up + trim-point jump (taken only as the answer to a `CatchUpRequest` the node sent below the point, `CatchUp` of `replica/catch_up.rs`; an unasked one makes the node ask); a follower pulls a gap from the beat's sender, and from the whole pool once its pulls at one chosen index outlast an election timeout (`PULL_FALLBACK_BEATS` at least, #349: a dead lane to a renamed leader).
- `node/{authority,quorum_reads}.rs` → `CheckQuorum`; the read path (`on_pre_read`, `on_read`: hold or refuse a `Read`, fill orphan votes up to a held read's index, `serve_held_reads`/`tick_held_reads`).
- `node/{gc,matchmaking,reconfigure}.rs` → GC wiring, matchmaking wiring, online reconfiguration (`reconfigure`, `order_configuration`: the operator's order of a configuration, stored as `WriteOp::StoredConfig` with its `Bound`, #1777 (campaign with the stored configuration); a matchmaker refuses a belief bound below its GC floor, `MatchRefusal::Released`, and the node stores the configuration it names ([`specs/tla/owner-config/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/owner-config/), `Stale`)). A refusal that names a later matchmaker set outside an open tally has one fold, `fold_late_successor` (`MatchRefusal::successor`).
- `node/query.rs` → `MatchQuery` → what a follower asks the matchmakers outside a campaign: the one `RetireCheck`, on a tag of its own, and the clock that asks it again under a leader (#1779 (remove the membership probe)).
- `node/{boot,acceptor,helpers,invariants}.rs` → boot path (`ColocatedNode::with_unbatcher_count`: the format marker does not keep the count, so a driver sets it at each boot), acceptor wiring, `adopt_configuration`, `assert_invariants`.
- `node/tests.rs` + `node/tests/*.rs` → unit tests, one file per concern. `node/tests.rs` is the
  shared harness: the nodes and clusters, the drain and the delivery (`drain`, `drain_writes`,
  `pump`, `deliver_filtered`), the leadership (`make_leader`, `close_window`) and the answers of
  the matchmakers (`campaign`, `matchmake`). `node/tests/messages.rs` builds
  each message that a test steps by hand from its plain shape (`beat`, `prepare`, `promise`,
  `accept`, `accepted`, `commit`, `match_reply`, `retire_answer`; the `Fields` trait sets one
  more field) and reads what a node sent (`sent_to`, `sends`, which refuse a kind that
  `Message::kind` does not give). A test file adds a helper only for its own concern.
- `proxy_leader.rs` → `ProxyLeader` → the second deployment (#142): the proxy leader of frankenpaxos (#1788 (C2 proxy leaders)): fan-out, fold and `Commit`, one round for each (slot, ballot), no timer, no re-send, no `Nack` relay (an acceptor's `Nack` goes to the leader); `proxy_leader/ready.rs` → `ProxyReady`. Its TLA+ model is [`specs/tla/proxy-leader/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/proxy-leader/) (#1188 (rework 2.9), #1788): a `Commit` only on a Phase-2 quorum of the configuration that the delegation carried. `ProxyLeader::new(id, &Config)` reads the bootstrap configuration and whether the deployment has matchmakers; the proxy keeps no belief and no pool. A delegation carries its configuration (matchmaker deployments only) and the leader's chosen watermark, which forgets the rounds below it; a duplicate delegation of a held round is ignored. A delegation or a leader's beat at a higher ballot forgets the rounds of the lower ones, and one below the highest ballot the proxy heard is ignored. A round inside the leader's own chosen prefix (a CTRL repair) or under the open fence of a move runs colocated, never through a proxy (`ColocatedNode::proxy_for`; D10 of `docs/design/paper-departures.md`).
- `replica_node.rs` → `ReplicaNode`, `ReplicaCounters` → the third deployment (#144); the replica `slot % replica_count` (`ReplicaId::replier_of`) answers the clients of a slot through `ReplicaReady::results` (with no replica tier, the leader's colocated replica answers, `node/learn.rs`); module doc holds the coupling analysis; `replica_node/ready.rs` → `ReplicaReady`; `replica_node/tests.rs` → three `ColocatedNode`s and two replicas over a hand-driven network.

Test-only:

- `test_support.rs` → the shared builders (`MemStorage::for_node`, `from_node`).
- `models.rs` + `models/` → the model checker `handover.rs` (the matchmaker handover of one journal) and `support.rs` (its seeded RNG and lossy mailbox). The proxy leader has no Rust model: the `proxy-leaders` walk of `consensus-sim` judges it.

## Public surface

Every module is `pub`, so every item has one path under its module (`paros_consensus::journal::Command`,
`paros_consensus::node::NodeCounters`, `paros_consensus::contract::limits::PROMISE_BATCH`). The root
re-exports only what a driver loop needs: the deployments (`ColocatedNode`, `Ready`,
`ProxyLeader`, `ReplicaNode`, `Matchmaker`, `MatchmakerReconfigurer`), the contract (`Config`,
`HardState`, `Limits`, `Message`, `Storage`, `WriteOp`) and the scalars (`Ballot`, `NodeId`,
`Slot`, `Value`). A deployment takes its `Limits` at construction (`ColocatedNode::new(storage,
limits)`), and reads them back with `limits()`; `set_election_timeout` stays a method, because a
driver draws a new timeout per election.

An item inside a module is `pub` only when a crate outside `paros-consensus` uses it (a driver,
`paros`, `paros-controller`, `paros-wasm`, `consensus-sim`, an example or a doc test), when a
`pub use` names it, or when a public doc tells a driver to use it: the checks a driver runs on
what it built (`Config::assert_valid`, `Limits::assert_valid`), the ceilings and the read window
of `Limits`, the cues of its cadence (`ColocatedNode::gc_pending`) and the counter fields of each
snapshot (`counters()`), which a driver exports. Everything else is `pub(crate)`. An item that only the crate's own tests call
stays `pub`, because a `pub(crate)` item with no caller outside the tests is dead code to the
compiler. A new item starts `pub(crate)`; it becomes `pub` in the pull request that gives it its
first user outside the crate. A public doc does not link to a `pub(crate)` item: it names the item
as code text (`rustdoc::private_intra_doc_links` fails the doc gate).

## Developer experience

A new user reads `README.md`, then the crate root's rustdoc (`src/lib.rs`: a quick start that
is a doc test), then `examples/grow.rs`. Keep the three in step with the API.

- Examples (Pierre, 2026-11-25: one example that grows the whole system): `examples/single_decree.rs`
  runs single-decree Paxos on `Decree` and `Acceptor`; a decree has no deployment, so it gives
  each `Acceptor` its disk itself. `examples/grow.rs` is the one tour of the deployments: one
  journal grows from three nodes to the whole deployment by reconfiguration, one stage per
  function, on the toy cluster. A new flavor or driver call gets a stage there, not a new
  example. Each claim of a trace is an assertion, and no example builds a node from the roles
  by hand: a reader copies what an example does. A change of the stages updates the step
  list in `README.md`, the root `README.md` and the table of `src/lib.rs`.
- `examples/common/cluster.rs` → `Cluster`, the toy cluster: the nodes with one `MemStorage`
  each, and from the `Config` the `Matchmaker`s (a `MemRegistry` each) and the `ProxyLeader`s;
  `add_replicas` starts `ReplicaNode`s at any time, and `restart_proxy` a `ProxyLeader`. The
  wire can lose a message (`settle_where`), and `take_delivered` counts what reached each process. `Cluster::pump` is the reference driver loop (persist, send,
  learn, advance). A new example that drives a deployment uses it and does not write a
  network of its own. `Cluster::tick` is the reference beat: `resend_matchmaking` and
  `resend_gc`, then `tick`. A reader copies
  the loop and the beat, so a new call that a driver makes on its clock goes into
  `Cluster::tick`, into "The beat" of `README.md` and into the contract of `src/lib.rs`.
  Stage 1 of `grow` elects by the clock (`set_election_timeout`, then `tick`); the later
  stages call `campaign`.
- The driver contract a new user meets, kept small: `Ready::committed` gives `replica::Committed`
  (a named struct, never a tuple); a node talks to the matchmakers through one bucket
  (`Ready::to_matchmakers`) and one entry point (`ColocatedNode::step_matchmaker`); `Storage`
  requires ten methods (the acceptor's votes and the learned log each have their own); the
  four methods of a deployment with matchmakers (`registration_fence`, `retire_mark`,
  `stored_config`, `phase2_opened`) have defaults for a plain deployment, and the default
  stops the boot of a deployment with matchmakers; a node
  with no election timeout counts its ticks in `NodeCounters::ticks_without_election_timeout`;
  a boot assertion on the read-back store names the node, the slot and the ballots.
- The small helpers of a driver, each with a doc example: `Ready::is_empty` (and the same on
  `ReplicaReady` and `ProxyReady`) ends a drain loop; `ColocatedNode::campaign` opens an election
  with no clock; `Config::with_peers` sorts and deduplicates a membership; `Message::kind`
  names a variant for a trace or a metric; `NodeId`, `Slot` and `Ballot` (`round.node`) have
  `Display`.
- A doc example is a test: `cargo test --doc -p paros-consensus` (CI `checks` job). A new
  public entry point of a driver gets one.
- A boot assertion on `Config` names the field that is wrong (`Config::assert_valid`, which
  `ColocatedNode::new` and `ReplicaNode::new` run; a driver can run it on a configuration it
  built).

## Local rules

- `ColocatedNode::assert_invariants` (`node/invariants.rs`, `pub(super)`) runs at boot and at
  the exit of every public mutating entry point; a new entry point calls it.
- Hard `assert!` only, never `debug_assert!`; every public fn that can panic has `# Panics`
  (clippy pedantic enforces it).
- `AcceptorConfig::try_new` / `try_with_counts` and `MatchmakerSet::try_new` are the
  only constructors (deserialisation included, through `TryFrom`); they answer a malformed
  membership with a `ShapeError`. `new` and `with_counts` panic on it, for values the
  program builds itself. A configuration from the wire or an operator goes through `try_*`.
- No tally compares a count against a threshold: every quorum question goes through `membership/`.
- `ColocatedNode::adopt_configuration` (`node/helpers.rs`) is the one way the configuration in force moves.
- A new observability counter is a field of `Counters` (`node/counters.rs`) and of the
  `NodeCounters` snapshot, never a loose `u64` getter.
- `record_own_round` (`node/phase2.rs`): a leader records every round it opens whenever its
  promise allows, so the allocator frontier is durable by construction; never skip it.
- No application and no snapshot (#186): a below-floor node jumps to a peer's trim point
  (`Message::TrimmedTo`, `WriteOp::TrimmedTo`) and never moves its promise.

## Tests & gates

- `cargo nextest run -p paros-consensus` — unit tests and the handover model checker.
- Model-checker env vars (the only ones this crate reads): `HANDOVER_MODEL_SEEDS`,
  `HANDOVER_MODEL_STEPS`, `HANDOVER_MODEL_TRACE` (`models/support.rs`, `env_or`).
- `cargo run -p paros-consensus --example <name>` for each of the two examples, and
  `cargo test --doc -p paros-consensus` for the doc examples (CI `checks` job).
- `cargo check --target wasm32-unknown-unknown -p paros-consensus` with and without
  `--no-default-features`; `cargo check -p paros-consensus --features serde` (CI `portability`).
- `RUSTDOCFLAGS="-D warnings" cargo doc -p paros-consensus --no-deps` (CI `checks` job).
- `scripts/mutants.sh` (`.cargo/mutants.toml`): a mutant of this crate must fail a test of
  this crate or of `consensus-sim` (add `-f <file>` to cut the set). CI runs the mutants of the lines a pull
  request changes (the `mutants` job of `.github/workflows/rust.yml`), and no other.
- Every change needs unit tests here, and a change to a protocol rule needs a Specular verdict
  before it merges (root `AGENTS.md`, `docs/specular.md`).

## Deps & constants

- Features (`Cargo.toml`): `default = ["tracing", "assertions"]`; deps `serde`, `tracing` and
  `moonpool-assertions` (a crates.io version), all optional. Zero deps with `--no-default-features`.
  `consensus-sim` uses the same moonpool version for every moonpool crate: advance them together.
- `probe!` observes only and compiles to nothing with the `assertions` feature off. Never
  reword a probe's message (the slot is its hash).
- Constants: the page ceilings and the read-window floor are in `contract::limits`;
  `HEARTBEAT_TICKS` and `REPAIR_TIMEOUT_ELECTIONS` are in `node`.
- The crate is public, published with `paros` and `paros-controller` at one version
  (`release-plz.toml`).
  release-plz creates and writes its `CHANGELOG.md`; never edit a changelog by hand.

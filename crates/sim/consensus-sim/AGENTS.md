# consensus-sim

Deterministic simulation testing of `paros-consensus` (#1197 (consensus-sim walks)): a seeded
random walk over the sans-IO roles, with moonpool-walk (moonpool #554). A seed is a run. The walk
delivers, drops, duplicates and reorders messages, crashes a party and restarts it from its disk,
and makes the moves of the clients and the clocks. After each step, the oracles judge the run.
Test only: `publish = false`, never a dependency of another crate.

## Rules

- **Depend on `paros-consensus` directly**, never on the `paros` facade (rule 3 of
  `crates/lib/paros/AGENTS.md`).
- **Drive the core through its public API only.** The core is never buggified and never mutated.
  The cluster is a driver: it honors the driver contract (`ready`, persist the writes, send the
  messages, `advance`) and crashes a party at the two points that the contract allows (before
  the persist, and between the persist and the send). A crash may also lose a suffix of the
  writes that no fsync covers yet: the contract fsyncs only a batch that `MustSync::for_batch`
  marks `Sync`, so a relaxed `SetChosenIndex` may be lost, and a node may boot with a shorter
  chosen prefix than it learned. The trace specs follow it: a `restart` event carries `upto`,
  and the restart step forgets the learned slots at or above it.
- **An oracle shares no code with the code it judges** (#909 (oracles that do not judge)). The
  Phase-2 rule (`oracle/quorum.rs`) is written again from the papers. Its one link to the core is
  a test that agrees with `AcceptorConfig::has_phase2_quorum` on every subset of small systems.
- **Every oracle has a control**: a `Mutant` planted in the driver or the disk, and a test in
  `tests/mutants.rs` that the oracle catches it. A new oracle gets its mutant in the same PR.
- **Every flavor names the sites it must reach** (`reach::*`), and `campaign` fails when no seed
  reaches one. A site name is at most 63 bytes: the assertion table keeps no more, and a cut
  name never matches (`campaign::try_campaign` refuses a longer one).
- **The campaign owns the assertion table** (`src/campaign.rs`). moonpool-walk judges every
  sometimes site it sees, the core's `probe!`s too. The campaign installs the table itself, so
  the walk judges no coverage, and the campaign judges only the sites of the flavor. The core's
  probes are judged once, over every walk, by `tests/coverage.rs`.
- **Every `probe!` of the core is reached** (#1199 (coverage-driven DST)). `tests/coverage.rs`
  walks every flavor with exploration on and judges the union against the probes that
  `probes::core_probes` reads from the source of `paros-consensus`. There is no list of excused
  probes (Pierre, 2026-11-19: no excuses in simulation, no allow lists). A new probe in the core
  is reached by a walk in the same PR: add the walk move, the flavor or the steer that bends the
  cluster to it, never a larger budget alone. Each flavor also makes every move it allows.
- **A steer bends the walk, never the core.** A steer is a choice of the driver that makes a
  rare state likely: an aimed fault (`cluster/faults.rs` strikes the split floor), a
  flavor with a small quorum or small pages. It stays a legal move of a real deployment.
- The moonpool rev of `moonpool-walk`, `moonpool-assertions` and `moonpool-tla` here is the rev
  of the `moonpool-assertions` line of `paros-consensus`: one copy of the assertion table.
- **A trace records only the steps that change the model's state** (#1198 (trace checking)). A
  step is recorded when its batch reached the disk; a message sent again is not a step. Each
  event names the action of the model it is, with every argument, so TLC follows the trace with
  no search.
- **Every trace spec extends a model that TLC checks and defines no step of its own** (#1306
  (trace specs extend the checked model)). A step of the code that the model does not have
  becomes a step of the model, with a TLC check and a control in its `checks.txt`, in the same
  PR. The trace spec binds each event to an action and checks what the event observes; an event
  that changes nothing is a stutter.
- **Every trace spec has a control**: a mutant that the oracles miss on some seed and TLC
  refuses (`tests/traces.rs`).
- **Every trace spec refuses the edits of its recorded traces** (#1308 (mutate recorded
  traces), `trace/mutate.rs`). A control shows that a check can fail; the edits show that the
  binding refuses what it must. A named edit drops, repeats, moves or changes one event of a
  recorded walk at the first place where no correct run records the result (a promise of a
  ballot not opened yet, a vote at a slot its ballot never proposed, a repeated first `Accept`
  of a (ballot, slot)), and TLC must refuse the edited trace at the edited event or after it.
  Each trace spec has at least 20 edits with a place. An edit that TLC accepts is a binding
  that accepts too much: fix the trace spec (or the walk, when it records a step that changes
  nothing), never the place of the edit to dodge it. A place is a fact of the trace, never a
  seed or an index. A new event kind gets its edits in the same PR. A step that the walk
  records once (the first `Accept` of a (ballot, slot), a registration, a GC ack) is refused a
  second time with `TracedBefore`.
- **Every trace spec names the rules its checked walks must meet** (`Spec::rules`,
  `cluster/trace/rules.rs`; #1231 (traced walks reach the rules)): a promise that reports a vote,
  a win above slot 0, three wins in one walk, a `Noop` gap fill, a vote, a learn, a `record`, a
  restart, and the rules of the spec's own flavor (a handoff with a pending slot and its
  install; a proxy commit after a proxy crash; a second configuration, a `Prepare` over two
  configurations and a GC request above frontier 0; a read basis from a beat, a reader that
  answers itself, a read after a completed write, an answer above the basis; a compaction that
  keeps a record, a trim jump, a promise after a compaction; a replica that boots again, moves
  its floor and serves a read after a completed write; a boot that reads a faulty record, a
  promise in pages that reports one, a win over it; a node that retires, rejoins and promises
  again; a matchmaker that freezes, a bootstrap that carries a registration, a vote in the
  successor decree, an activation, a registration after a handover, and two handovers in one
  walk; a proxy commit under a configuration that a reconfiguration selected, and a win on half
  of a grid). TLC accepting a walk that never takes a
  step judges nothing, and an empty trace meets no rule. A new rule of a trace spec gets its
  rule here in the same PR; when the walks cannot meet it, add the walk move or the steer, as
  for a probe.

## Map

- `campaign.rs` → `try_campaign` / `campaign`: run a `Walk`, then check the expected sites.
- `probes.rs` → `core_probes`: every `probe!` site of `paros-consensus`, read from its source.
- `oracle.rs` + `oracle/` → the safety oracles, independent of the core:
  - `quorum.rs` → `Phase2Rule`: a majority, or `acks` votes in one column of a grid.
  - `ledger.rs` → `Ledger`: the durable votes and promises of every node, each ballot bound to
    the configuration the matchmakers registered for it. Oracles `ONE_VALUE`, `COMMIT_BACKED`,
    `PERSIST_BEFORE_SEND`, `LEARNED_CHOSEN`, `JOURNAL_FOLD`, `PREFIX_SHRINKS` (the durable
    chosen prefix never shrinks: a crash may take back only what no fsync covered),
    `ONE_PROPOSAL` (every `Accept` that a node or a proxy sends at one `(slot, ballot)` carries
    one command, across a handoff, a restart and a duplicated `Relinquish`; #1292 (duplicated
    Relinquish)), `CHAIN_TRUE` (every record of the chain of segments that a matchmaker holds is
    the one the chosen log gives: a start and an end each at the slot after a chosen `Roll` that
    the journal rules fold into the next segment, the replicas that `Roll` named, and the boundary
    state, term included, that the journal rules fold after it; judged after each publish and each
    handover step at a matchmaker), `ROUTE_TRUE` (a `Commit` that a leader sends to the replicas of
    a segment names a slot whose every slot below is chosen, and the segment and replicas that the
    journal rules fold the chosen log below it into: R4d and R6 of §4.7; judged on each batch;
    `ROUTE_ON_PREFIX` is its R4d half), `TRIM_TRUE` (a replica of a segment stops as trimmed only
    once the chosen prefix seals its segment and its `first_seq` reaches the next position at the
    seal: R6 and R7 of §4.7; judged when a replica turns trimmed), `HEAL_TRUE` (the heals of a
    segment that a chain holds sit on the set that the chosen log gives the segment at its
    `Roll`, each on the set of the one before it, with one value for each heal number across
    every chain: R8 of §4.7, `specs/tla/heal-chain/`; judged with `CHAIN_TRUE`).
  - `journal.rs` → `JournalSpec`: the single-writer journal contract
    (`docs/journal/02-data-plane.md` §J2.1-§J2.3, §J2.6 (tag `journal-design-a`)) written again, folded over the
    commands the ledger knows chosen. `JOURNAL_FOLD`: every party folds each slot to the outcome
    these rules give (so every party folds it the same way). It never calls
    `paros_consensus::journal::state`; it uses the core's types as data only.
  - `reads.rs` → `Reads`: `READ_SEES_WRITES`, a leaderless read sees every write that completed
    before it started.
  - `healed.rs` → goal 2 for the journal controller (#1564 (journal controller, version 1)):
    `HEALED` (after the settle rounds, each member of the configuration in force runs and the
    fresh controller is `Steady`, or it holds `NoSpare` for a member that is down while no
    spare runs, counted by the driver; and each node that runs outside it, that a configuration
    named or that leaves the cell, retired once the leader made a floor effective),
    `NO_FALSE_SILENCE` (once the faults stop, an order of
    the fresh controller removes no member that runs). It never calls the rules of
    `paros_consensus::controller`.
- `cluster.rs` + `cluster/` → `Cluster`, the model of a deployment of `ColocatedNode`s, and its driver
  loop. `Flavor` (`cluster/flavor.rs`) says what the cluster holds (acceptors, quorum system, proxy
  leaders, replicas, matchmakers, spares, late spares, matchmaker spares), which optional moves
  are on (`Flavor::allows`) and the `Limits` of every party (`Flavor::paged` puts every page
  at its floor, so the paging branches run). The journal's client (`Client` in `cluster.rs`)
  pipelines its writes as the writer of `docs/journal/02-data-plane.md` §J2.2 (tag `journal-design-a`) does: it
  writes at the next position it believes free, continues from the position a refusal names,
  retries one of its last writes unchanged, and writes under a superseded uuid on purpose.
  `Mutant` is the bug of a control run: a planted driver bug that
  an oracle or a trace check catches. `cluster/sites.rs` holds each party with its disk. The liveness judge (`Cluster::converged`): once the faults stop, one leader
  stands with no open round, and every node and replica that is not retired learned its log.
  The moves beyond the clients and the clock (#1225 (walk moves for the unreached probes)):
  - `cluster/faults.rs` → `Action::Rot`: a disk loses the value of one record and keeps its
    identity (`MemStorage::rot`, CTRL's faulty entry), at most one faulty copy of a slot that no
    node trimmed; a scrub may find it while the node runs (`ColocatedNode::repair_record`). The split
    floor (`Cluster::split_floor`): a slot that one node trimmed, that a second node still holds,
    and that a node which did not trim it has not learned chosen. Half the rots, and half the
    compactions of a flavor with rots, strike there: every copy left below the trim point rots,
    and the nodes that hold a copy or trimmed the slot stop. The walk restarts them; a lagging
    node can then win with a promise quorum of faulty copies, its repair blocks, and the trim
    point resolves it. Below a trim point a fault on every copy loses nothing: the trim point
    carries the journal state. Flavor `disk-faults-3` has three acceptors, so a promise quorum
    holds one peer beside the candidate.
  - `cluster/retire.rs` → `Action::Retire` (the operator retires a node on an effective GC floor or
    on the floor a beat carried, and never one that a reconfiguration it asked for above the
    floor names), `Action::Rejoin` (a retired node boots again, or a running non-member
    rejoins), `Action::Admit` (a node, a replica or a proxy leader admits a late spare to its pool; until
    then a configuration that names the spare is outside that party's pool, and a proxy ignores
    a delegation that carries it; `reconfigured-compartments` has a late spare for this). The
    pools of the nodes and replicas catch up at the calm, and those of the proxy leaders at the
    settle rounds, so a reconfiguration onto the late spare in the quiet phase meets a proxy
    that ignores its delegations.
  - `cluster/control.rs` → the two journal controllers of a flavor with `controllers` (#1564):
    each tick the driver gathers the `feedback()` of every party that runs (in the chaos, one
    feedback in four is lost), the fresh controller observes each round at once and the stale
    one `LAG` rounds late, both decide with `controller::evaluate` under `POLICY`, and the driver
    carries each order with `reconfigure`, `check_retirement` and `may_retire`. Rule 6 orders no
    more once the matchmakers checked a node at the floor in force (a check at an earlier
    floor does not count: the check binds to the belief of its floor), so the driver keeps each `Retire` it carried and
    calls the node's `may_retire` at each tick until the node retires (`finish_retirements`). At the calm, one
    member of the configuration in force stops for good (`stop_for_good`). The last node of the
    pool is never offered as a spare, so rule 6 retires it once a floor is effective.
  - `cluster/heal.rs` → the heals of a flavor with `LastSite::Healed` (R8 of §4.7): each node's
    driver holds a `Healer` with its heal round on disk; in a quarter of the proposals the
    operator orders at a node whose fold sealed the first segment the next heal (the sealed set
    from `ColocatedNode::sealed_segment`, the heals from the chain of a matchmaker of its set),
    the swap of the first and the last site, and half the orders meet a second order at another
    node for a drawn set, so two healers run one heal; in every flavor with matchmakers each
    node and replica reads the heals (`read_heals`) every `HEAL_READ_TICKS` ticks (every third
    beat), and the matchmakers answer them (`Wire::Heal`, `Wire::HealReply`).
  - `cluster/handover.rs` → `Action::Handover`: each node's driver holds a
    `MatchmakerReconfigurer`, starts a handover to a target from the matchmaker pool, finishes
    a frozen generation it meets, adopts a chosen set, and republishes it to a matchmaker left
    behind.
  - `cluster.rs` → `Action::MoveRound` (a leader moves a stuck round to another column,
    `ColocatedNode::move_round`), and a client retry inside `Action::Propose` (the same records
    at a position written before).
  - `cluster.rs` → `Action::Usurp` (a node that does not lead campaigns while a leader stands,
    `ColocatedNode::campaign`) and two steers for the leadership that a higher ballot passed:
    before the faults stop, a leader misses every message that would depose it (`deafens`) but
    hears each `Commit`, and a leader move takes such a leader first (`pick_leader`).
  - `cluster.rs` → a crash loses a suffix of the writes that no fsync covers yet, in half of the
    crashes that have one (`LOST_UNSYNCED`).
- `cluster/trace.rs` + `cluster/trace/` → `Tracer`, `ClusterEvent`, `Spec`: the steps of a cluster walk as
  events, and the trace specs that judge them. `encode.rs` writes every event in one encoding;
  `multi_paxos.rs`, `proxy_leader.rs`, `leader_handoff.rs`, `matchmaker.rs`, `reads.rs`,
  `truncation.rs`, `compartments.rs`, `faults.rs` and `handover.rs` each say which events their
  spec keeps (`Spec::keeps`, a list of the model's own steps). Every spec of `node/` keeps the floor steps
  (`Fold`, `Compact`, `Trim`): a node that jumps to a trim point learns from it on, so a spec
  that dropped the jump refuses a correct learn after it. `node.rs` defines the constants of
  the ten trace specs of `specs/tla/node/`; `handover.rs` defines those of its own model. A
  proxy round that ends with no decision (a relayed `Nack`, or an eviction of `ProxyLeader::tick`) is a `Close`. In a batch, the tracer writes the votes that
  are not the leader's own round and each trim jump before the learns, and each compaction
  after them: a node learns a value it holds, from its trim point on. `reads.rs` records the
  read basis, the answers and the served reads; `truncation.rs` the journal fold of each slot (`Fold`, from the first party that
  applies it) and each floor a node writes; `compartments.rs` the learns, the walk, the floors
  and the boot of a read replica; `faults.rs` each page of a promise (`Page`, with its faulty
  reports) and each record a boot reads faulty (`Rot`); `handover.rs` the handover steps of a
  matchmaker (`MmStop`, `MmBoot`, `MmVote`, `MmActivate`), read from its durable state before
  and after it steps a request. `rules.rs` → `Rule`,
  `Spec::rules`: the steps each spec's checked walks must take.
- `decree.rs` → `DecreeModel`: single-decree Paxos (`paros_consensus::decree`), three acceptors
  and two proposers, for each `Phase1Rule`. `DecreeEvent` and `trace` are its steps for
  `specs/tla/decree/DecreeTrace.tla`.
- `trace/mutate.rs` → `Edit`, `edits`: the named edits of a recorded trace (#1308), each
  with the rule a correct run keeps and the place it finds.
- `trace.rs` → what every trace check shares: `spec` (a trace spec of `specs/tla/`),
  `require_tlc`, `Ranks` (the code's ballots as the model's `1..NB`), the names of nodes.
- `batcher.rs` → `BatchModel`: the batcher and the unbatcher (Compartmentalized Paxos §3.5).
  `BatchEvent` and `trace` are its steps for `specs/tla/batcher/BatcherTrace.tla`;
  `BatchMutant::ReverseLane` is the control.

## Tests and seeds

- `tests/flavors.rs` → one walk for each flavor: single decree, Multi-Paxos on three and on five
  (with truncation), the handoff, grid quorums, acceptor partitions, proxy leaders (on a majority
  and on a grid), replicas, leaderless reads, every compartment, the batcher, matchmakers with
  reconfiguration, matchmakers with every compartment, disk faults (on five and on three), retirement
  and rejoin, the matchmaker set handover, and leaderless reads on matchmakers whose pools lag
  (`lagging-reads`, #1228 (stale read by a lagging reader)), and Multi-Paxos on five steered
  toward compactions (`compaction`, `Steer::Compacting`: a client claims an unclaimed journal
  and often truncates, and the first leader that compacts steps down once), every compartment
  steered the same way (`compartments-compaction`), and retirement steered toward retirements
  (`retiring`, `Steer::Retiring`: half the client moves are operator moves, and the operator
  retries the node it asked the matchmakers to check), and every compartment with matchmakers
  steered toward reconfigurations (`reconfiguring`, `Steer::Reconfiguring`: a quarter of the
  client moves are reconfigurations), and matchmakers steered toward the `Roll` (`segments`,
  `Steer::Rolling`: a quarter of the proposals are `ColocatedNode::roll`, with the same replicas
  or two pool nodes, and half the admitted rolls step the leader down; recovery pages of one, and
  in the chaos phase a slow driver holds back the recovery pages of half the leaders that still
  have values to propose again, until the next roll, which goes to such a leader first; it must
  reach a valid `Roll`, two `Roll` rounds open at once, a trim jump past a `Roll`, and a `Roll`
  admitted while the recovery still holds values to propose again, and a publish of a segment's
  end that a majority of the matchmakers holds), the same walk with three replica sites as the
  replicas of the first segment (`segment-replicas`, `Config::segment_replicas`: they report it
  held, the acceptors drop its unreleased records at the `Hold`, a replica that lagged while
  a `Truncate` released it stops as trimmed, and the last site sleeps until the settle rounds
  (`LastSite::Sleeper`), so that only a peer can serve it when it boots (`PEER_ONLY`); the
  liveness judge takes a sealed replica as done at its end and a trimmed one as done), the same
  walk with four replica sites (`segment-reseat`, `LastSite::Added`: the first three are the
  replicas of the first segment, the last sleeps until the settle rounds, and a quarter of the
  proposals are a `SetReplicas` while the leader's tail is the first segment: half replace the
  first site by the last, half name every site (refused once the first site is removed); in half
  the seeds the first site sleeps through its removal too; it must reach an admitted
  `SetReplicas`, a removed replica that stops there, a removed sleeper that stops there, a
  refused `SetReplicas` and an added replica that seals its segment; the liveness judge takes a removed replica
  as done at its stop, and asks nothing of a site that no set of its segment named), the same
  walk with the heal of the sealed first segment (`segment-heal`, `LastSite::Healed`: four
  replica sites, the last asleep until the settle rounds and outside the first set; heals
  ordered at the nodes, two at once in half the orders; it must reach a chosen heal, its
  publish to a majority, a second heal, a preempted healer and one that adopts the other's
  vote, a leader and a replica that learn a heal, a segment held at a heal's version, and the
  added site sealed; the liveness judge asks every member of the last heal's set to hold the
  segment and to know that heal), the same walk across handovers of the matchmaker set
  (`segment-heal-handover`, two matchmaker spares and `Action::Handover`: it must reach a
  handover, a heal chosen after one, and a healer that meets a later set), and the journal controller (`healing`: matchmakers,
  three spares and two controllers; a member stops for good at the calm, and the controllers
  replace it and retire the spare that leaves; the operator makes no move). 60 seeds each in CI; `lagging-reads`
  takes 120. The `lagging-reads` walk is steered (`Steer::LaggingReader`) and is the control of
  #1228: with the reader gated on its belief ballot, seeds 67, 71 and 99 serve a stale read that
  `READ_SEES_WRITES` catches.
- `tests/mutants.rs` → each oracle catches its mutant (`Mutant::DropOrders`: the driver drops every order of the controllers, caught by `HEALED`; `Mutant::DropRetires`: the driver drops every `Retire` order, so the
  node that leaves runs on, caught by `HEALED`; `Mutant::LateView`: the fresh controller sees the stale rounds, caught by `NO_FALSE_SILENCE`; `Mutant::EarlyPublish`: a leader's driver
  publishes the end of the tail segment as the leader admits a `Roll`, caught by `CHAIN_TRUE`;
  `Mutant::RouteFromTail`: a leader's driver routes each `Commit` to the replicas of the tail
  segment of the leader's fold, caught by `ROUTE_TRUE`;
  `Mutant::RouteOnDecision`: a leader's driver routes the `Commit` of a slot above its fold to the
  replicas of its tail segment at the decision, never past a `Roll` it holds above its fold (one bug), caught by `ROUTE_ON_PREFIX`;
  `Mutant::CorruptTrimSegment`: a trim jump
  that carries the next segment, caught by the journal rules, whose spec folds the `Roll`;
  `Mutant::ForgeTrimRelease`: a trim point to a replica shaped as a release (its state one segment
  on, its head `first_seq` at that state's next position), caught by `TRIM_TRUE`;
  `Mutant::HealOffSeal`: the order of a heal takes a sealed set that the fold never gave, caught by
  `HEAL_TRUE`).
- `tests/differential.rs` → the differential check of the core (#1101 (one Belief role, one
  copy of the retained log)): every flavor walks 12 fixed seeds, and the cluster folds every
  batch that a node, a proxy leader or a replica hands its driver into one FNV-1a digest
  (`Cluster::ready_digest`). `tests/differential.txt` holds the digests. A change that says it
  changes no behaviour of the core leaves the file as it is; a pull request that changes the
  core's behaviour or a walk on purpose writes it again (`DIFFERENTIAL_WRITE=1`) and names the
  change.
- `tests/coverage.rs` → coverage-driven simulation (#1199): every flavor, and nine of them with
  small pages, walk with exploration on (moonpool-walk's `Walk::explore`): a run that passes a
  site for the first time, or covers a new edge of the core, is branched, and its children
  replay it up to that step and then draw a new schedule. The gate is the union over all walks:
  every core probe reached, every allowed move made. Its budget is its own (`SEEDS` = 300 root
  seeds, `EXPLORE` = 10), and CI runs it as it is. Each walk runs in a process of its own (the
  ignored test `one_walk`, started again from the same binary), one per CPU (`COVERAGE_JOBS`):
  a process has its own branch counters, so a walk branches the same way whatever runs beside
  it. CI splits the walks over two shards, each a job of at most 30 minutes: a shard
  (`COVERAGE_SHARD=i/2`) walks the walks whose index is `i` modulo 2 and saves what each
  reached (`COVERAGE_SAVE`), and the `coverage` job judges the union of the saved walks
  (`COVERAGE_FROM`), which fails when a walk is missing. Branch coverage needs the instrumented
  build that CI's `coverage-shard` jobs run:
  `RUSTC_WRAPPER=$PWD/scripts/sancov-rustc.sh SANCOV_CRATES=paros_consensus cargo nextest run
  --release --target-dir target/sancov -p consensus-sim --test coverage --no-capture`. Without
  it, `moonpool_explorer::sancov_edges_covered_live` returns 0 and only the probes steer. The
  `test` job of CI leaves the gate out (it is too long in debug). The `Coverage nightly`
  workflow runs it with 900 root seeds from a first seed that moves with the date.
- `tests/traces.rs` → model-based trace checking with TLC (moonpool-tla, moonpool #550): the
  walks of each flavor are a behaviour of the flavor's model, and TLC refuses a seed of each
  control that the oracles pass. Single decree against `decree/`; every cluster flavor against
  `node/`, the implementation model of `ColocatedNode`: the proxy leaders against
  `node/ProxyLeaderTrace` (control: a proxy that keeps its rounds across a crash,
  `Mutant::KeepProxyRounds`); the handoff against `node/LeaderHandoffTrace` (control: a handoff
  that rewinds the frontier, `Mutant::RewindHandoff`); every flavor without matchmakers against
  `node/MultiPaxosTrace`; the matchmakers and the `healing` flavor against `node/MatchmakerTrace`; the lagging reads
  against `node/ReadsTrace` (controls: a read fence below the promise, a hidden watermark); the
  `compaction` flavor against `node/TruncationTrace` (control: a compaction past the fold);
  every compartment against `node/CompartmentsTrace` (control: a replica read with no quorum);
  the flavors `disk-faults` and `disk-faults-3` against `node/FaultsTrace` (control: a promise
  that hides a faulty record); the `retiring` flavor against `node/RetireTrace` (control: a
  retirement with no evidence); the `reconfiguring` flavor against `node/MatchmakerGridTrace`
  (control: an early GC request on a grid, `Mutant::EarlyGc` on `reconfigured-compartments`);
  the batcher walk against `batcher/` (control: a lane sent out of push order); the `handover`
  and `segment-heal-handover` flavors against `generations/` (control: a bootstrap that lost a registration,
  `Mutant::ShrinkBootstrap`). The tests
  `tlc_refuses_the_edited_*` apply every edit of `trace::mutate` to the recorded walks of each
  trace spec (the first seed and the seeds that meet a new rule; 40 seeds of the decree and
  batcher walks) and require a refusal at or after the edited event; an invariant of the trace
  that breaks there counts as a refusal. The tracer writes the record of a learn before the
  learn, and the `Learn` of `node/` asks for it, so `LearnRecordsHeld`
  holds at every state of a trace; the control drops the record of a learn and TLC refuses the
  learn (`tlc_refuses_a_learn_with_no_record_*`). CI runs both in release in the `trace-edits`
  job of `rust.yml`, not in the debug `test` job. A retiring or a reconfiguring walk has 250 quiet steps, a healing walk 120 (the order to
  replace a member follows the calm, and 250 quiet steps keep too many events), the others
  10: a retirement needs a leader that stands while its GC floor becomes effective, and a
  delegated round under a new configuration needs a leadership of it that settles. Every
  control searches from seed 1, never from a seed picked by hand. A cluster walk has
  150 chaos steps. Each test searches the seeds (at most 300, oracles on, no TLC) and TLC checks
  the first seed and each seed that meets a rule of the spec that no checked seed met before; a
  walk of more than 200 kept events is skipped (TLC grows faster than the trace). The test fails
  when a rule stays unmet. About eight minutes in release on four CPUs. TLC (`tlc`) is in the nix
  dev shell; a missing TLC fails the test (`require_tlc`), never skips it. CI runs the trace checks
  in the two `traces` jobs of `rust.yml` for a change of the code (`refusals` and `rest`, in debug;
  the edits in `trace-edits`), and in the `traces` job of the `TLA` workflow for
  a change of `specs/tla/` alone that reaches a folder of a trace spec (`scripts/ci-plan.py`). That job runs in four shards (`--partition count:i/4`), so each
  shard stays well under the 30 minutes of a CI job. Knobs: `TRACE_SEEDS`, `TRACE_FROM`, `TRACE_SEARCH`,
  `TRACE_CHAOS`, `TRACE_MAX_EVENTS`, `TRACE_DUMP`.
- A long run: `MOONPOOL_WALK_SEEDS=1500 cargo nextest run --release -p consensus-sim`. One seed:
  `MOONPOOL_WALK_SEED=17`. The other knobs: `MOONPOOL_WALK_FROM`, `_STEPS`, `_TAIL`, and
  `_EXPLORE` (the runs each root seed may add). A failure in a branched run prints its timeline:
  `MOONPOOL_WALK_TIMELINE=17@120:9e37…` runs it again alone.
- A red seed is a finding. Reproduce it alone, find the cause, and fix the core with a red unit
  test first, or fix the oracle with the reason in the commit message.

## Not traced yet

Every cluster flavor has a trace spec (#1198 (trace checking), #1231 (traced walks reach the
rules)). The `segment-heal-handover` walk is traced against `generations/`, as the `handover`
walk is, and no trace spec follows the steps of the heal decree at the matchmakers
(`specs/tla/heal-chain/`): `HEAL_TRUE` alone judges them. Every cluster trace spec extends `node/`, so one model judges the log, the
matchmaking, the GC, the proxy rounds and the handoff of every walk (#1343 (merge proxy and
handoff into the node model)).

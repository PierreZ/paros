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
- **One list of flavors.** `for_each_flavor!` (`cluster/flavor.rs`) names the constructor of
  every flavor, once. `Flavor::all`, the walks of `tests/flavors.rs`, the coverage gate and the
  differential check all read it, so a new flavor is one line there. A flavor that a second one
  covers (the same parties, a subset of its moves) goes: merge its sites into the larger one.
- **Every flavor names the sites it must reach** (`Flavor::reach`, from `reach::*`), and
  `campaign` fails when no seed reaches one. A site name is at most 63 bytes: the assertion table keeps no more, and a cut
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
- The moonpool version of `moonpool-walk`, `moonpool-assertions`, `moonpool-tla` and
  `moonpool-explorer` here is the crates.io version of the `moonpool-assertions` line of
  `paros-consensus`: one copy of the assertion table.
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
  restart, and the rules of the spec's own flavor (a proxy commit after a proxy crash; a second configuration, a `Prepare` over two
  configurations and a GC request above frontier 0; a read basis from a beat, a round on a basis
  that a later win passed, a read after a completed write, an answer above the basis; a compaction that
  keeps a record, a trim jump, a promise after a compaction; a replica that boots again, moves
  its floor and serves a read after a completed write; a boot that reads a faulty record, a
  promise in pages that reports one, a win over it; a node that retires; a matchmaker that freezes, a bootstrap that carries a registration, a vote in the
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
    one command, across a restart and a duplicated delegation; its control is
    `Mutant::TornFanout`, a driver that sends each copy of an `Accept` after the first with
    another command), `REPLY_RAN` (a reply gives a request the outcome it ran to; control
    `Mutant::CorruptReply`).
  - `journal.rs` → `JournalSpec`: the single-writer journal contract
    ([`docs/journal/02-data-plane.md` at 1c225fd](https://github.com/PierreZ/paros/blob/1c225fd1f3b5ac57846a92bba8f8a375225fb071/docs/journal/02-data-plane.md) §J2.1-§J2.3, §J2.6) written again, folded over the
    commands the ledger knows chosen. `JOURNAL_FOLD`: every party folds each slot to the outcome
    these rules give (so every party folds it the same way). It never calls
    `paros_consensus::journal::state`; it uses the core's types as data only. It has the
    multi-writer rules too (`JournalSpec::new(WriterMode::Multi)`), and their oracle
    `ONCE_IN_JOURNAL`: a multi-writer write lands once (control `Mutant::ResendNewId`).
  - `reads.rs` → `Reads`: `READ_SEES_WRITES`, a leaderless read sees every write that completed
    before it started.
  - `healed.rs` → goal 2 for the journal controller (#1564 (journal controller, version 1)):
    `HEALED` (after the settle rounds, each member of the configuration in force runs and the
    fresh controller is `Steady`, or it holds `NoSpare` for a member that is down while no
    spare runs, counted by the driver; and each node that runs outside it, that a configuration
    named or that leaves the cell, retired once the leader made a floor effective),
    `NO_FALSE_SILENCE` (once the faults stop, an order of
    the fresh controller removes no member that runs). It never calls the rules of
    `paros_controller`.
- `cluster.rs` + `cluster/` → `Cluster`, the model of a deployment of `ColocatedNode`s, and its driver
  loop. Its oracle `REPLIER`: the replica `slot % replicas` answers a slot, and with no replica
  tier only a node that leads answers (control `Mutant::MisroutedResults`).
  `Flavor` (`cluster/flavor.rs`) says what the cluster holds (acceptors, quorum system, proxy
  leaders, replicas, matchmakers, spares, late spares, matchmaker spares), which optional moves
  are on (`Flavor::allows`) and the `Limits` of every party (`Flavor::paged` puts every page
  at its floor, so the paging branches run). The journal's client (`Client` in `cluster.rs`)
  pipelines its writes as the writer of [`docs/journal/02-data-plane.md` at 1c225fd](https://github.com/PierreZ/paros/blob/1c225fd1f3b5ac57846a92bba8f8a375225fb071/docs/journal/02-data-plane.md) §J2.2 does: it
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
    floor names; the walk never names a removed node id again), `Action::Admit` (a node or a replica admits a late spare to its pool; until then a
    configuration that names the spare is outside that party's pool; a proxy leader keeps no
    pool; `reconfigured-compartments` has a late spare for this). The pools catch up at the
    calm. `Steer::HeldCheck` (`retiring-handover`): when the operator
    asks a check before the settle rounds, half the time a member of the node's matchmaker set
    stops and stays down, and a handover starts toward a set without it, so only the rest of
    the pool can name the new set to the check (#1734 (retire check stalls on an inactive
    matchmaker)); it comes back once the node believes a set without it, or at the settle
    rounds. In the `Steer::Retiring` and `Steer::HeldCheck` walks the operator comes back on
    each beat to the node whose check it asked (`follow_check`), as rule 6 of
    `paros-controller` asks `may_retire` at each tick: once the check passed, the retirement
    follows.
  - `cluster/control.rs` → the two journal controllers of a flavor with `controllers` (#1564):
    each tick the driver gathers the `feedback()` of every party that runs (in the chaos, one
    feedback in four is lost), the fresh controller observes each round at once and the stale
    one `LAG` rounds late, both decide with `paros_controller::evaluate` under `POLICY`, and the driver
    carries each order with `reconfigure`, `check_retirement` and `may_retire`. Rule 6 orders no
    more once the matchmakers checked a node at the floor in force (a check at an earlier
    floor does not count: the check binds to the belief of its floor), so the driver keeps each `Retire` it carried and
    calls the node's `may_retire` at each tick until the node retires (`finish_retirements`). At the calm, one
    member of the configuration in force stops for good (`stop_for_good`). The last node of the
    pool is never offered as a spare, so rule 6 retires it once a floor is effective.
  - `cluster/handover.rs` → the owners of the matchmaker set (#1766 (one owner)): two owner
    parties (`Party::Owner`), each with a `MatchmakerReconfigurer` and no disk (a new run id at
    each restart), that crash and restart at each phase of a handover. `Action::Handover` asks
    a random owner for a handover to a target from the matchmaker pool. At each beat an idle
    owner follows the rules of `specs/tla/handover-heal/`: it tells each matchmaker left behind
    the set in force, finishes a stopped set toward its own target, and hands over a set with a
    stuck member (a spare in its place, or the set to itself). A node starts no handover; it
    only adopts a chosen set and tells a matchmaker left behind. A matchmaker may be wiped at
    any generation (`may_wipe`: a majority of each set that a store or an owner holds keeps
    its state, and no more wipes than spares); a wiped one never serves under its id again
    (`judge_wiped`). Two steers: an owner crashes at the chosen set and its bootstraps in
    flight are lost, and an owner starves one member of the bootstrap after the first write
    closed, then crashes at the chosen set. Flavor `owner-heal` (`Steer::StarvedMember`)
    starves a member from the start of every handover, crashes the owner once every other
    member serves the chosen set, loses every bootstrap of that set to the member until the
    chaos ends, and does not crash the member until the set it lacks is healed, so only a
    handover of the set to itself brings it in. Flavor `later-wipe`
    (`Steer::LaterWipe`) keeps the last spare from a crash at generation 0 and, on every beat
    of the chaos, wipes a wipeable member of a later set in force.
  - `cluster/writers.rs` → the writers of a multi-writer journal (`specs/tla/many-writers/`):
    three clients, each with one request in flight, that write and truncate at once, send
    their request again with the same id to any leader (at their move and at their timeout on
    the clock, in every phase), and send the calls of the other writer mode. Its oracle
    `WRITER_ANSWERED`: once the faults stop, no writer waits (the liveness judge asks it
    first; control `Mutant::Pipeline`, two requests in flight).
  - `cluster.rs` → a client retry inside `Action::Propose` (the same records at a position
    written before). The core heals a stalled log by a new round on its own clock (`tick`, the
    `Recover` of frankenpaxos); the tick marks `reach::RECOVER_ROUND` when a leader opened one,
    and the `NoRecover` mutant (no recovery: the leader's timer off, every `Recover` dropped)
    must leave a walk with a slot that never heals.
  - `cluster.rs` → `Action::Usurp` (a node that does not lead campaigns while a leader stands,
    `ColocatedNode::campaign`) and a steer for a deposed leader: before the faults stop, a
    leader misses every message that would depose it (`deafens`) but hears each `Commit` (a
    `Commit` above its ballot ends its leadership).
  - `cluster/readers.rs` → the client readers (#1790): one `Reader` beside each node and
    replica, named `ReaderId(host)`, that never crashes; `route` sends an answer to
    `Audience::Reader` to its host's address. `Action::Read` picks a live host, learns its
    read basis, and reads (one in four a sequential read at the highest index answered so far)
    with the `Read` sent to the host or, one in four, to any node or replica, so that a replica
    on a newer basis refuses it (`reach::READ_REFUSED`). A reader's round carries one to four
    reads, drawn per seed. The tracer gives each round of each reader one token.
  - `cluster.rs` → a crash loses a suffix of the writes that no fsync covers yet, in half of the
    crashes that have one (`LOST_UNSYNCED`).
- `cluster/trace.rs` + `cluster/trace/` → `Tracer`, `ClusterEvent`, `Spec`: the steps of a cluster walk as
  events, and the trace specs that judge them. `encode.rs` writes every event in one encoding;
  `multi_paxos.rs`, `proxy_leader.rs`, `matchmaker.rs`, `reads.rs`,
  `truncation.rs`, `compartments.rs`, `faults.rs` and `handover.rs` each say which events their
  spec keeps (`Spec::keeps`, a list of the model's own steps). Every spec of `node/` keeps the floor steps
  (`Fold`, `Compact`, `Trim`): a node that jumps to a trim point learns from it on, so a spec
  that dropped the jump refuses a correct learn after it. `node.rs` defines the constants of
  the nine trace specs of `specs/tla/node/`; `handover.rs` defines those of its own model. A
  proxy round never closes with no decision: it stays pending until a later delegation's
  watermark forgets it, or the proxy crashes. In a batch, the tracer writes the votes that
  are not the leader's own round and each trim jump before the learns, and each compaction
  after them: a node learns a value it holds, from its trim point on. `reads.rs` records the
  read basis, the answers and the served reads; `truncation.rs` the journal fold of each slot (`Fold`, from the first party that
  applies it) and each floor a node writes; `compartments.rs` the learns, the walk, the floors
  and the boot of a read replica; `faults.rs` each page of a promise (`Page`, with its faulty
  reports) and each record a boot reads faulty (`Rot`); `handover.rs` the handover steps of a
  matchmaker (`MmStop`, `MmBoot`, `MmVote`, `MmActivate`), read from its durable state before
  and after it steps a request. `rules.rs` → `Rule`,
  `Spec::rules`: the steps each spec's checked walks must take; `exists!` writes a rule that one
  event meets. `tests/traces.rs` picks the walks that TLC checks with one search (`search`).
- `decree.rs` → `DecreeModel`: single-decree Paxos (`paros_consensus::decree`), three acceptors
  and two proposers, for each `Phase1Rule`. `DecreeEvent` and `trace` are its steps for
  `specs/tla/decree/DecreeTrace.tla`.
- `trace/mutate.rs` → `Edit`, `edits`: the named edits of a recorded trace (#1308), each
  with the rule a correct run keeps and the place it finds.
- `trace.rs` → what every trace check shares: `spec` (a trace spec of `specs/tla/`),
  `require_tlc`, `Ranks` (the code's ballots as the model's `1..NB`), the names of nodes.
- `batcher.rs` → `BatchModel`: the batcher and the unbatcher (Compartmentalized Paxos §4.1-§4.2).
  `BatchEvent` and `trace` are its steps for `specs/tla/batcher/BatcherTrace.tla`;
  `BatchMutant::ReverseLane` is the control. Its leader lands a batch through a model of the
  client table, so `RUN_ONCE` judges the batcher (it keeps each request's id across re-sends);
  control `BatchMutant::NoTable`.

## Tests and seeds

- `tests/flavors.rs` → one walk for each flavor of `for_each_flavor!` (a test named as its
  constructor), over `Flavor::seeds` seeds (60; `lagging-reads` takes 120) of
  `Flavor::chaos_steps` chaos steps each (600; `proxy-leaders` and `retiring-handover`
  take 4,800), plus the single decree
  and the batcher. The `proxy-leaders` walk is the judge of the proxy leader: besides its
  commits, new rounds and crashes, a proxy must ignore a duplicate delegation, ignore a
  delegation, and forget the rounds that a watermark or a later ballot passed
  (`reach::PROXY_*`, read from `ProxyLeader::counters`). The flavors: plain Multi-Paxos (`multi_paxos`), acceptor
  grid of `2 × 3` with every Phase 2 colocated (`grid`: a column with a node down holds its
  rounds until a new round of the leader gives them another column), proxy leaders on a majority
  (`proxies`), every compartment on a `2 × 2` grid (`compartments`: proxies, replicas, reads,
  truncation), many writers on a multi-writer journal over every compartment (`many_writers`,
  `cluster/writers.rs`), Multi-Paxos on five steered toward compactions (`compaction`,
  `Steer::Compacting`: a client claims an unclaimed journal and often truncates, and the first
  leader that compacts steps down once), every compartment steered the same way
  (`compartments_compacting`), disk faults (on five and on three), matchmakers with
  reconfiguration, matchmakers with every compartment (`reconfigured_compartments`), and the
  same steered toward reconfigurations (`reconfiguring`, `Steer::Reconfiguring`: a quarter of
  the client moves are reconfigurations), retirement, and the same steered toward
  retirements (`retiring`, `Steer::Retiring`: half the client moves are operator moves, and the
  operator retries the node it asked the matchmakers to check; half of its reconfigurations
  that start are followed by a campaign of a node that has not heard them, half of them (before
  the settle rounds) hold one node back, deaf until the operator retires a node, then
  campaigning at once with the configuration it stores, and half of the
  checks on a heard floor come from a second controller that asks the check of a node that a
  reconfiguration names, and half of the reconfigurations that start race such a check of a node
  they name, #1692 (no leader after a check of a named node)), leaderless reads on matchmakers
  whose pools lag (`lagging_reads`, #1228 (stale read by a lagging reader)), the matchmaker set
  handover, and the journal controller (`healing`: matchmakers,
  three spares and two controllers; a member stops for good at the calm, and the controllers
  replace it and retire the spare that leaves; the operator makes no move; `Steer::OrderedRestart`:
  before the settle rounds, half the controller orders that start a move reboot the leader at once, so it
  boots with the order stored and campaigns with it). The `lagging_reads`
  walk is steered (`Steer::LaggingReader`): a read goes to the reader beside a lagging node,
  which reads on that node's old basis, and an answer above it ends the round
  (`reach::READ_SUPERSEDED`).
- `tests/mutants.rs` → each oracle catches its mutant (`Mutant::DropOrders`: the driver drops every order of the controllers, caught by `HEALED`; `Mutant::DropRetires`: the driver drops every `Retire` order, so the
  node that leaves runs on, caught by `HEALED`; `Mutant::LateView`: the fresh controller sees the stale rounds, caught by `NO_FALSE_SILENCE`.)
- `tests/differential.rs` → the differential check of the core (#1101 (one Belief role, one
  copy of the retained log)): every flavor walks 12 fixed seeds, and the cluster folds every
  batch that a node, a proxy leader or a replica hands its driver into one FNV-1a digest
  (`Cluster::ready_digest`), every flavor of `Flavor::all` and two with small pages.
  `tests/differential.txt` holds the digests. A change that says it
  changes no behaviour of the core leaves the file as it is; a pull request that changes the
  core's behaviour or a walk on purpose writes it again (`DIFFERENTIAL_WRITE=1`) and names the
  change.
- `tests/coverage.rs` → coverage-driven simulation (#1199): every flavor of `Flavor::all`, and
  the nine of `PAGED` with small pages, walk with exploration on (moonpool-walk's `Walk::explore`): a run that passes a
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
  `Mutant::KeepProxyRounds`); the flavors `multi_paxos`, `grid`, `proxies`, `compartments`, `many_writers` and
  `compaction` against `node/MultiPaxosTrace`; the matchmakers and the `healing` flavor against `node/MatchmakerTrace`; the lagging reads
  against `node/ReadsTrace` (controls: a read fence below the promise, a hidden watermark); the
  `compaction` flavor against `node/TruncationTrace` (control: a compaction past the fold);
  every compartment against `node/CompartmentsTrace` (control: a replica read with no quorum);
  the flavors `disk-faults` and `disk-faults-3` against `node/FaultsTrace` (control: a promise
  that hides a faulty record); the `retiring` flavor against `node/RetireTrace` (control: a
  retirement with no evidence); the `reconfiguring` flavor against `node/MatchmakerGridTrace`
  (control: an early GC request on a grid, `Mutant::EarlyGc` on `reconfigured-compartments`);
  the batcher walk against `batcher/` (control: a lane sent out of push order); the `handover`
  flavor against `generations/` (control: a bootstrap that lost a registration,
  `Mutant::ShrinkBootstrap`). The tests
  `tlc_refuses_the_edited_*` apply every edit of `trace::mutate` to the recorded walks of each
  trace spec (the first seed and the seeds that meet a new rule; 40 seeds of the decree and
  batcher walks) and require a refusal at or after the edited event; an invariant of the trace
  that breaks there counts as a refusal. A learn writes no vote, so the tracer records a vote
  only at or above the node's promise (it asserts so). CI runs the edits in release in the `trace-edits`
  job of `rust.yml`, not in the debug `test` job. A retiring or a reconfiguring walk has 250 quiet steps, a healing walk 120 (the order to
  replace a member follows the calm, and 250 quiet steps keep too many events), a lagging-reader
  walk and any other walk with matchmakers 40 (a leader asks for GC some beats into the calm),
  the others 10: a retirement needs a leader that stands while its GC floor becomes effective, and a
  delegated round under a new configuration needs a leadership of it that settles. Every
  control searches from seed 1 up to one bound that every control shares (`MUTANT_SEEDS` in
  `tests/traces.rs`, `SEEDS` in `tests/mutants.rs`), never a seed or a bound of its own: a walk
  change moves the seed at which a bug shows, and a control that finds none gets a steer
  (Pierre, 2026-12-03: no pinned seed). A cluster walk has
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
rules)). Every cluster trace spec extends `node/`, so one model judges the log, the
matchmaking, the GC, the proxy rounds and the leadership of every walk (#1343 (merge proxy and
handoff into the node model)).

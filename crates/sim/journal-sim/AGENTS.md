# journal-sim

Test only. The simulation of one journal under moonpool-sim (stage 1 of the
journal plan: <https://claude.ai/artifact/MwHhXTvf22h5sRTFfnHhZS>, tab
"Stage 1: the journal").

- `src/operation.rs`: the four calls, their answers, the block of the
  hash chain (`Block`, `Digest`), and the changes of the operator
  (`Change`, `ChangeAnswer`): members, moves, retirements, handovers of the
  matchmakers. The simulation's own types: they copy no
  type of a paros crate, so a judge cannot agree with a bug because it
  shares its code.
- `src/event.rs`: the one event stream and its `Registry`, in the state of
  the iteration, outside the simulated processes, so it survives reboots.
- `src/judge.rs` and `src/judge/`: the six judges (chain, fresh reads,
  fence, inputs, votes, settle; votes also turns red on any event of a wiped
  acceptor, on a record below the promise that is not a catch-up, a
  rewrite of a held vote or the write-back of a damaged record, and on the
  send of a vote written below the promise: a stale accept). Pure state
  machines over the stream. The judge of inputs holds each input that the journal must refuse (the unset leader uuid, an
  empty write, a write at `u64::MAX`, a set leader to zero or to its old
  leader or from a leader that never led, a change with no member, outside
  the pool or from a forged tag or generation, a retire of a node that
  retired) to its exact refusal: never an acceptance, never another
  answer; no change is refused "round exhausted", and the pool of nodes is
  the one that the topology drew (`Event::Pool`), never the system's own
  answer. `fence` and `fresh reads` share `judge::Leaders`: a leader is
  replaced once a `Leader` answer or a view that names its successor
  proves it. `settle` is the judge of
  the quiet tail (Pierre, 2026-12-12: no excuses, the system always
  converges to a stable state): after the faults stop, every change of
  members that started ends (a move, a retirement, a handover of the
  matchmakers, the heal of a wiped node), one live node leads, each member
  follows its configuration, each matchmaker of the set in force serves
  it, no view of the nodes still declares a move (`Event::OpenMoves`), and
  a last write is acknowledged. The journal must stay settled in one
  leadership for `STEADY_WINDOWS` windows of beats (`Event::Pace`), as the
  polls of the quiet tail see it (`Event::Poll`). It reads the reports that the tasks
  give in their feedback (`Event::NodeReport`, `Event::MatchmakerReport`).
- `src/inputs.rs`: the input classes of each call and each change (the
  leader, the position, the size of a write, the `max` of a read, the set
  of a move...), judged from what the caller knew when it sent the call.
  The workload records the classes of each call (`Event::Input`) and a
  campaign counts the seeds that drew each one, so the test at the
  message level asks for every class in `CLASSES`. `OUTSIDE_THE_CONTRACT`
  lists the classes that the contract leaves to the caller (a uuid that
  led before, a move that names a node that left, a retire of a node
  outside the configuration or outside the pool): the workload never
  draws them. The journal controller retires the nodes that left; the
  operator only asks a retire of a member or of a retired node, as edges.
- `src/edges.rs`: the calls that a careful client never makes (the
  unset or a foreign leader, an empty write, a write past the end or at a
  taken position, a record above the byte limit, reads below the first or
  past the last position, `max` 0 or `u32::MAX`, truncates past the end
  that let every record go, odd set leaders), and the weights of the kinds
  of call of a seed. Each seed turns each edge on with odds of three in
  four and draws its rate; a client takes each case of an edge that is on
  early, then at the rate. The operator has its own edges (moves from a
  stale or forged tag, onto the members in force, outside the pool, onto
  no member, with a repeated node, onto one, two or four nodes, while a
  move runs; retires of a member and of a node that retired; the same
  shapes for a handover). An odd write links to H at its position (from
  the log of the run when the position may be the end), so the chain stays
  whole when the journal takes it rightly, and breaks when it takes it
  wrongly.
- `src/workload.rs`: the workload. The writers write one hash chain
  (Pierre, 2026-12-11): `H = hash(H, b)`, `N + 1`, and an `AppendBlock`
  event with `N` and `H` for each acknowledged block. A block is padded
  to fill its record (`Block::pad`); the padding comes from the nonce, so
  the chain judge sees a changed byte. Each run draws its write limits
  once (`src/writes.rs`: the paros limits of 1,024 records and 10 MB, or a
  small limit that a few blocks reach) and records them as the first event;
  writes sit at the edge of the limits and one step above it. The chain
  judge turns red when a write is refused `TooLarge` inside the limits or
  taken above them, and when a read is not exactly
  `min(max, next_seq - from, page)` blocks. Swarm testing of the
  kinds of call. The `Operator` moves the journal onto a new majority of the
  pool and hands the matchmaker set over to 3 or 5 matchmakers of the
  matchmaker pool, when the swarm turns it on (swarm ids 4 and 6). It books no node that it saw as a member or that voted. It never
  retires a node: every seed runs one or two journal controllers, and they
  retire the nodes that left (Pierre, 2026-12-12). Swarm id 7 turns wipes on
  from the wipe level; such a seed only hands the matchmakers over. Steer:
  every seed of the reboot level moves (the attrition
  aims at moves), and a seed that truncates also writes. Swarm
  id 5 restarts each controller task alone, from the reboot level, after
  two beats to 10 seconds of life, until the quiet tail
  (`controller_restarts_on`); the controller tasks are placed freely, so a
  crash or a wipe of their process restarts them too. A
  handover is a compare-and-set on the generation that it read. The quiet
  tail waits until the judge of the quiet tail says the journal settled,
  writes one more block, reads the whole journal, and waits until the
  journal settled again (the last reports are the ones the judge reads);
  each wait ends only once the journal stayed settled in one leadership for
  `STEADY_WINDOWS` windows of beats.
  A member is silent at two windows of beats in a row, as the journal
  controller counts it; one missed window heals. A node that left and
  forgot it was named is a spare again: the tail books it, and the move
  must end.
- `src/level.rs`: the fault levels, from no fault family to every family
  (the `buggify!` points of the system under test fire at every level). No
  process is lost for good at any level. Near the limit (Pierre, 2026-12-12):
  no fault budget sits below the edge. The shard gate bounds kills and cuts
  by what the journal declares (`max_dead` is the count of processes), the
  attrition pushes a shard to its edge on half of its rounds and aims at
  moves, and from the wipe level the system's kill policy judges each wipe
  on the live state (no wipe budget).
- `src/topology.rs`: the topology that each seed draws: the tasks that
  the system under test draws (`Shape`), the processes that moonpool
  draws (1 to 8; 4 to 8 at the wipe levels), and how much the tasks share
  processes: a degree drawn per seed (Pierre, 2026-12-12) from a normal
  spread around the middle and as often near each extreme
  (`collocation`). Each process gets one task first, so no process is
  idle (moonpool draws fault victims among all processes, and a fault on
  an idle one tests nothing); the degree then gives how many of the other
  tasks pile up on one process (`piled`), from all of them to none.
- `src/runner.rs`: the runner. It starts the tasks of each process at each
  boot, declares the data of the journal with `shard!` when the system
  gives its holders (`Shape::holders`; paros-journal declares its own), and
  gives each
  task a `Recorder`. Thin wrappers around the storage and the network of a
  task call the recorder; the code of the task does not know that it is
  observed. The registry keeps only what a judge reads. A task that stops
  with `Stop::Disk` (its disk failed a call) makes its process crash
  itself and restart (`Event::DiskFailed`): a task never goes on after a
  failed write (fsyncgate), and the restart reads only what the disk
  holds. Any other stop (`Stop::Broken`) fails the seed.
- `src/must_reach.rs`: the must-reach list, each rare path that the
  nightly run must reach on some seed of some level, with the rule it
  proves: marks (`probe!` of paros-journal and paros-consensus,
  `assert_sometimes!` of journal-sim) and counts of the workload, plus
  every class of `CLASSES`. `README.md` shows the same list as a table.
  `src/bin/nightly.rs`: the nightly run (`run <level> <seeds> <hits>`, then
  `judge <hits>...`), started by `.github/workflows/journal-sim-nightly.yml`
  at every green level. A red seed or an unreached entry fails the night;
  nothing starts a fix by itself.
- `src/system.rs`, `src/campaign.rs`: what a system under test gives, and
  the run of many seeds at one level.
- `src/under_test.rs` and `src/under_test/`: the system under test, one
  journal of `paros-journal` (2F + 1 nodes, 0 to 3 spare nodes, 2M + 1
  matchmakers and 0 to 2 spare matchmakers, drawn), run by the runner, with a handle as the client.
  Every network is `Framed`: a packet larger than the frame of the runtime
  (`PacketTooLarge`) fails the seed. A
  node that retired is never started again in its iteration (`Retired`). Half of the seeds draw the pace of the journal controllers
  (`controller_pace`: a feedback fresh for 1 to 8 beats, a member silent
  after 1 or 2 windows, a beat of 25 to 250 ms), so a controller acts
  while the leader recovers or while a move is not collected yet. Half of
  the seeds give up a handover after 2 to 20 beats with no progress
  (`handover_stall`), so a handover given up in its decree is finished on
  a new round that adopts the earlier vote; half of the seeds run small
  pages of the core (`core_pages`: recovery, promise, re-send and apply
  pages of 1 to 8 entries), so a long one walks its continuation. A seed that wipes
  disks (`workload::wipes_on`, from the wipe level) also runs one or two journal
  controllers (placed freely: a task of their own that may share a process
  with a node), has a spare node at least, keeps the matchmakers in the first process
  (`Shape::kept`, `Placement::split`), and publishes a `KillPolicy` judged on
  the live state, with no budget: moonpool wipes only a process with no
  matchmaker, whose loss leaves each configuration that the journal declares
  a majority of nodes that are not lost, and a fresh spare elsewhere for each
  lost node that a declared configuration names, until its heal ends (the
  shard gate is the second guard). The operator moves the journal on wipe
  seeds too: it names no wiped node, and books its spares first
  (`System::may_book`), so it never takes a spare that a heal needs. The
  judge of the quiet tail turns red on a wiped member while a fresh spare
  is free; red on any wiped member waits for the controller to heal a lost
  node before one that only restarts (#1746 (stricter journal-sim judges),
  item 4). A node of a wiped process (moonpool's `WipeLedger`) gets a blank disk, records
  `Event::Wiped` once, runs `run_node` on its blank disk, which must refuse
  it (`TaskError::Blank`, else the seed is red), and never runs again; `ParosJournal::rebooking_wiped` is the planted
  break that formats it again under its old id, `ParosJournal::past_the_edge` the
  planted break that lets the kill policy go one node past a majority, and
  `ParosJournal::stale_accepts` the planted break of a node that takes an
  accept late, below its durable promise, writes the vote and answers it
  (`stale.rs`: two wrappers around the node, outside the core);
  `ParosJournal::planted` takes a planted break of a change (`planted.rs`). Each leader
  feedback is checked: every configuration in force is declared (`shard!`) in some view,
  so the kill policy protects it. `recorded.rs` holds the
  wrappers that call the `Recorder` (at a boot, the votes and the records that the disk
  reports damaged, the reports of the feedback of nodes and matchmakers, and the
  successor that a matchmaker writes: the matchmaker set in force moves on it,
  before the replaced set withdraws its views); `disks.rs` formats the stores of
  paros-journal-moonpool on the simulated disk, once at the first boot of a
  task, and knows which disks a wipe made blank and which tasks lost their
  state to damage. A store error that
  `paros_journal_moonpool::storage::is_damage` (evidence of damage: rot, a
  misdirected or phantom write, a latent sector error) loses the state of
  the node: it never runs again under its id (`Event::Damaged`), as a wiped
  node. A matchmaker store takes no storage fault (Pierre, 2026-12-13: the
  fault tolerance of matchmakers is not decided yet), so its refusal is a
  finding. From the rot level, the aimed rot
  (`aimed_rot.rs`, a `FaultInjector`, on half of the seeds) rots one byte of
  the payload of the newest vote of a node that is ahead, restarts it, and
  then stops the leader: the next election needs the rotted node and lacks
  the other copy, so the leader keeps a repair probe open while a member is
  silent (rule 8 of `paros-controller`). Every step goes through the shard
  gate and the kill policy. The stores publish their
  layout as whole copies in the shards of the journal, so the shard gate
  of moonpool places damage only where the journal can lose that copy. Any
  other refusal (a broken rule of the store) fails the seed, and any other
  store error is `Stop::Disk`. The network is paros-journal-moonpool on
  moonpool-rpc: one runtime for each task (at the task's `ip:port`) and one
  for each connection of the workload. The only module that knows a paros
  crate.
- `tests/paros_journal.rs`: the journal at each level (calm, reboot,
  messages, cuts, long down, wipe, torn write, rot, top), green on drawn
  topologies, with every kind of answer, a started move, a retirement, a
  started and a finished handover of the matchmakers, and a `shard!` move
  that starts and ends; at the calm level every kind of
  recorded event; at the reboot level an attrition strike on a moving
  shard, and a leader that fills the orphan vote that a member reports on
  its beat ack (#1709 (orphan vote blocks reads)); at the message level
  every input class (`src/inputs.rs`) and each refusal that the odd inputs
  ask for; at the wipe level a wiped node, and the journal settles with no
  wiped node in the configuration in force (the heal), a seed
  loses more than one process, a controller task restarts, the move that
  heals the journal comes from a controller that restarted after the last
  wipe, and two controllers order a move in the same beat; at the
  torn-write, rot and top levels a failed disk (`Event::DiskFailed`) and a
  wipe; at the rot level a node and a matchmaker whose store refused on
  damage, a faulty record reported at a boot, and the journal heals. The planted
  break of a wiped node that comes back under its id turns red in the
  judge of votes, the planted break one node past the edge turns a seed
  red, and at the reboot level the planted stale accept that answers turns
  red in the judge of votes, at the send. The three planted breaks of a
  change (`under_test::planted`: a move that never ends, a retirement that
  waits for its check for ever, a handover left half done) each turn red
  in the judge of the quiet tail. These campaigns run in the
  `journal-sim` job of CI, in the `campaigns` profile (release, with debug
  assertions and overflow checks on); the `test` job leaves them out.
- `tests/must_reach.rs`: the list names real marks (each message is in a
  source, each count is a kind of journal-sim), every probe of
  paros-journal is on it, and `README.md` holds the same list.
- `tests/judges.rs`: each judge on hand-written histories: the correct one
  is green, and each planted break is red at its event.
- `tests/runner.rs`: the runner on its own small stand-in: acceptors of single-decree Paxos on the simulated disk
  and network, with the recording wrappers. Green on drawn topologies with
  no fault and with reboots; the planted break "send, then write" turns
  every seed red in the judge of votes.

Rules: the absolute rule of the root `AGENTS.md` (no exception in
simulation). A judge is never made less strict to pass a level. No test
names a seed. The judges and the operations use no paros crate: only
`src/under_test.rs` does.

CI: a pull request that changes only this crate (or Markdown) runs only its
tests, with no job of the consensus core (`scripts/ci-plan.py`, `JOURNAL`).
A new journal crate joins `JOURNAL` there and in `.github/workflows/rust.yml`,
and gets a line in `PAGE_OF` of `website/site/src/pages/index.astro` (the
site build fails without it).

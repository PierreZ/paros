# journal-sim

Test only. The simulation of a journal, or of several on the same machines, under moonpool-sim (stage 1 of the
journal plan: <https://claude.ai/artifact/MwHhXTvf22h5sRTFfnHhZS>, tab
"Stage 1: the journal").

- `src/operation.rs`: the four calls, their answers, the block of the
  hash chain (`Block`, `Digest`), and the changes of the operator
  (`Change`, `ChangeAnswer`): members, moves, retirements, handovers of the
  matchmakers. The simulation's own types: they copy no
  type of a paros crate, so a judge cannot agree with a bug because it
  shares its code.
- `src/event.rs`: the event stream of each journal of the run (`JournalRef`)
  and its `Registry`, in the state of the iteration, outside the simulated
  processes, so it survives reboots. `judge::reds_of_run` judges each stream
  alone and names the journal in each red.
- `src/judge.rs` and `src/judge/`: the nine judges (chain, fresh reads,
  fence, inputs, votes, once, writers, settle, answered; writers judges a journal
  with many writers (`Event::Writers`): each write lands once and whole at
  the position its answer names, after each write acknowledged before it
  was sent, never after its refusal; in every writer mode it also holds
  one request in flight for each client of the table (`Event::Sent`,
  `Event::Replied`); chain, inputs and fence read the
  writer mode too; once turns red when two results of
  one request of the client table name two outcomes (`Event::Reply`, from
  every result that a node or an unbatcher sends): the request ran two
  times; votes also turns red on any event of a wiped
  acceptor, on a record below the promise that is not a catch-up, a
  rewrite of a held vote or the write-back of a damaged record, and on the
  send of a vote written below the promise: a stale accept). Pure state
  machines over the stream. The judge of inputs holds each input that the journal must refuse (the unset leader uuid, an
  empty write, a write at `u64::MAX`, a set leader to zero or to its old
  leader or from a leader that never led, a change with no member, outside
  the pool or from a forged tag or generation, a retire of a node that
  retired) to its exact refusal: never an acceptance, never another
  answer; a move to fewer than three nodes, and any move of a single
  journal (`Event::FirstMembers`), never starts; no change is refused
  "round exhausted", and the pool of nodes is the one that the topology
  drew (`Event::Pool`), never the system's own answer. `fence`,
  `fresh reads` and `inputs` share `judge::Leaders`: a leader is replaced
  once `Leader` answers or views that name its successors prove that as
  many of its leads ended as it may have had (a uuid may lead again).
  `settle` is the judge of
  the quiet tail (Pierre, 2026-12-12: no excuses, the system always
  converges to a stable state): after the faults stop, every change of
  members that started ends (a move, a retirement, a handover of the
  matchmakers, the heal of a wiped node), one live node leads, each member
  follows its configuration, each matchmaker of the set in force serves
  it, and a last write is acknowledged. The journal must stay settled in one
  leadership and one matchmaker set in force for `STEADY_WINDOWS` windows of
  beats (`Event::Pace`), as the polls of the quiet tail see it
  (`Event::Poll`). The set in force stays inside the matchmaker pool of the
  topology (`Event::MatchmakerPool`, recorded beside `Event::Pool`). It reads the reports that the tasks
  give in their feedback (`Event::NodeReport`, `Event::MatchmakerReport`).
- `src/inputs.rs`: the input classes of each call and each change (the
  leader, the position, the size of a write, the `max` of a read, the set
  of a move...), judged from what the caller knew when it sent the call.
  The workload records the classes of each call (`Event::Input`) and a
  campaign counts the seeds that drew each one, so the test at the
  message level asks for every class in `CLASSES`. `OUTSIDE_THE_CONTRACT`
  lists the classes that the contract leaves to the caller (a move that
  names a lost or retiring node): the workload never draws them. A
  `SetLeader` to a uuid that led before is drawn: the uuid wins again.
  The operator draws a move that names a node that answered that it
  retired as an edge: it never takes effect. A node that left is a spare
  again (departure M3); the operator retires a spare as an edge, only
  while no member is lost and another spare stays.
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
  move runs; retires of a member, of a node that retired and of a node
  outside the pool; the same
  shapes for a handover). An odd write links to H at its position (from
  the log of the run when the position may be the end), so the chain stays
  whole when the journal takes it rightly, and breaks when it takes it
  wrongly.
- `src/workload.rs`: the workload. A seed with many writers (three in
  eight, `under_test/writers.rs`) writes blocks that link to nothing under
  the unset uuid with no position, sends a write again after `Unknown`
  only under its ticket (the same request of the client table,
  `Handle::write_ticket`), and ends its quiet tail with three writers that write at once,
  each until its writes are acknowledged (`writers_answered`). With one writer, the writers write one hash chain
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
  matchmaker pool, when the swarm turns it on (swarm ids 4 and 6). A node that left is a spare again (departure M3), so it may name
  one; it names no node that retired, that a matchmaker holds retired or that
  it asked to retire. It retires a spare as an edge while no member is lost
  and another spare stays, and asks again until the node retires. Swarm id 7 turns wipes on
  from the wipe level; such a seed only hands the matchmakers over. Steer:
  every seed of the reboot level moves (the attrition
  aims at moves), and a seed that truncates also writes. Swarm
  id 5 restarts each controller task alone, from the reboot level, after
  two beats to 10 seconds of life, until the quiet tail
  (`controller_restarts_on`); the controller tasks are placed freely, so a
  crash or a wipe of their process restarts them too. Swarm id 8 turns the
  crowd on: 100 to 250 clients each make one call at once, so the
  client table that a truncation seals outgrows a metainfo block. A
  handover is a compare-and-set on the generation that it read. The quiet
  tail waits until the judge of the quiet tail says the journal settled,
  writes one more block, waits until the journal settled again, reads the
  whole journal, and settles and reads again while a report that came
  during the reads leaves the journal unsettled or not steady (the last
  reports are the ones the judge reads); each wait ends only once the journal stayed settled in one leadership for
  `STEADY_WINDOWS` windows of beats, and the leader's view names no next or
  older configuration (`System::stale_shards`).
  A member is silent at two windows of beats in a row, as the journal
  controller counts it; one missed window heals. A node that left is
  a spare again, voted or not: the tail ends only once each such node
  served as a member of a settled configuration since the faults stopped,
  and books it until then; the move must end.
- `src/level.rs`: the fault levels, from no fault family to every family
  (the `buggify!` points of the system under test fire at every level). No
  process is lost for good at any level. Near the limit (Pierre, 2026-12-12):
  no fault budget sits below the edge. moonpool's fault engine decides
  every reboot, wipe and storage fault on what the journal declares
  (`shard!`, `record!`): each set keeps a majority of clean copies; it
  chooses its faults from what the rule allows, pushes shards to their
  edge on some seeds, and counts no wipe. Every group of processes takes
  the kinds of fault that `Level::kinds` gives.
- `src/topology.rs`: the topology that each seed draws: the tasks that
  the system under test draws (`Shape`), the groups of processes it puts
  them in (`Group`: moonpool gives each group its own machines, draws its
  count, and gives it a fault rule, `GroupFaults`), and how much the tasks
  of a group share its processes: a degree drawn per seed (Pierre, 2026-12-12) from a normal
  spread around the middle and as often near each extreme
  (`collocation`). Each process gets one task first, so no process is
  idle (moonpool draws fault victims among all processes, and a fault on
  an idle one tests nothing); the degree then gives how many of the other
  tasks pile up on one process (`piled`), from all of them to none. One
  degree per seed serves every group.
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
  holds. Any other stop (`Stop::Broken`) fails the seed. A run of several
  journals (`Tasks::journals`) starts each task once for each journal in the
  same process, and the first stop of any of them ends the process.
- `src/must_reach.rs`: the must-reach list, each rare path that the
  nightly run must reach on some seed of some level, with the rule it
  proves: marks (`probe!` of paros-journal and paros-consensus,
  `assert_sometimes!` of journal-sim) and counts of the workload, plus
  every class of `CLASSES`. `README.md` shows the same list as a table.
  `src/bin/nightly.rs`: the nightly run (`run <level> <seeds> <hits>`, then
  `judge <hits>...`; `canary <level> <seeds>` runs each seed twice under the
  determinism canary), started by `.github/workflows/journal-sim-nightly.yml`
  at every green level. A red seed or an unreached entry fails the night;
  nothing starts a fix by itself.
- `src/system.rs`, `src/campaign.rs`: what a system under test gives, and
  the run of many seeds at one level. `Campaign::workload` runs another
  workload under the same levels, and `ParosJournal::one_writer` with
  `ParosJournal::open` gives it a handle of the journal:
  `replicated-state-machine-sim` builds on them.
- `src/under_test.rs` and `src/under_test/`: the system under test, one
  journal of `paros-journal` (2F + 1 nodes, or one node in a single
  journal on `SINGLE_ODDS` of the seeds, 0 to 3 spare nodes, 2M + 1
  matchmakers and 1 or 2 spare matchmakers, drawn), run by the runner, with a handle as the client.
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
  pages of 1 to 8 entries), so a long one walks its continuation. Each
  seed draws zero to two batchers and zero to two unbatchers
  (`MOST_BATCHERS`): with none, the handle sends its requests to the node
  it believes leads, and the leader replies to it. Each seed draws zero,
  two or three proxy leaders (`PROXY_LEADER_COUNTS`): with none, the
  leader runs the Phase 2 of each slot itself. Four
  groups of processes (`Tasks::groups`): the nodes and spare nodes
  (`Dynamic`: the journal declares them), the matchmakers and spare
  matchmakers (`Dynamic`: the owner declares the set in force, the set
  before it until a majority of the new set serves, and the matchmaker
  pool, which keeps as many clean copies as the set the owner chose
  last, so a lost member always has a spare), the two or three journal controllers,
  one on each machine (`Random`), and the batchers, the unbatchers and the proxy leaders
  (`Random`: they hold nothing). A matchmaker takes every fault of its
  level: a wipe or a store that refuses on damage loses it for good
  (`Event::MatchmakerLost`), a blank one must refuse its store, and the
  owner replaces it with a spare. `owners.rs` logs each step of a handover
  that each run of a controller sends, for the marks of the owner (#1766
  (matchmaker failure: one owner), rule 9: a reboot at each step, a change
  of owner, two owners with two targets, a lost target member, a set
  handed over to itself). A seed that wipes disks (`workload::wipes_on`, from the wipe
  level) has a spare node at least, and so does a seed whose operator
  moves the journal (`workload::moves_on`). The operator moves the journal on wipe
  seeds too: it names no lost node (`System::may_book`, which reads the
  wipes of the fault timeline, so a wipe that did not reach its next boot
  counts): the fault engine takes a machine that a declaration adds as a
  whole copy. The judge of the quiet tail turns red on any wiped member
  (#1746 (stricter journal-sim judges), item 4): the fault engine keeps a
  spare for each lost member (the node pool), and a copy on a process that
  is down does not count for the next fault (moonpool #669). Each member that
  a booked or declared move takes out gives up its copy of the pool first;
  a node that left counts again once every controller offers it. A
  node whose store a wipe deleted
  (`Disks::wiped`: a wipe of its process, from the timeline, after its
  format) gets a blank disk, records `Event::Wiped` once, runs `run_node`
  on its blank disk, which must refuse it (`TaskError::Blank`, else the
  seed is red), and never runs again under its id: it answers that it is
  lost (`run_lost_node`), as a node whose store refused on damage does.
  Its machine then runs a new node under a new id (`incarnation`: task
  `t + n * STRIDE`, its own port, its own disk directory; #1869 (pool
  refills)), with the `JournalConfig` of the journal plus its own address,
  and records `Event::Joined` once. The machine starts it only once no
  shard of the nodes names a lost node of the machine (`freed`): moonpool counts the copies of a shard by machine, so a new
  node on the machine of a lost member would count as that member's copy.
  It then deletes the files of each lost store of the machine
  (`Disks::clear_node`): moonpool reads the copies of a machine from every
  file on its disk, and damaged files left there would keep the new node's
  copy damaged.
  The new node announces itself to the controllers and, while it knows no
  leader or is a spare, to the nodes it knows, which admit it to their pool
  and pass it on to the leader; the controllers offer it as a spare. The judges
  key it by its own task id, and the judge of the inputs takes the pool as
  the drawn one plus each node that joined. `ParosJournal::rebooking_wiped` is
  the planted break that formats it again under its old id (its machine
  runs no new node), and
  `ParosJournal::stale_accepts` the planted break of a node that takes an
  accept late, below its durable promise, writes the vote and answers it
  (`stale.rs`: two wrappers around the node, outside the core);
  `ParosJournal::planted` takes a planted break of a change (`planted.rs`).
  `writers.rs` draws the writer mode of a seed and holds the two planted
  breaks of the writer rules (`ParosJournal::writer_break`, many writers
  on every seed): a wrapper of the handle's network that sends each copy
  of a request under a new client of the table (the judge of the writers
  turns red), or speaks for every pseudonym as one client (the judge of
  the writers sees two requests of one client in flight). With a break or
  without, it records each request on the wire and each reply
  (`Event::Sent`, `Event::Replied`).
  From the torn-write level on, `full_disk.rs` fills the disk of one
  process that holds data for 0.5 to 10 s, one to three times on half of
  the seeds; moonpool's fault engine judges each `ENOSPC` like a failed
  write. From the rot level on, moonpool may fail one disk at a time: its
  calls park until the process reboots onto a replacement disk, and the
  time limit of one storage I/O (`Bounded` of paros-journal-moonpool, with
  `Tunables::storage_timeout`, around every store in `disks.rs`) makes a
  hung task stop with a disk error.
  At the rot levels two nemeses aim at the records of the nodes:
  `record_rot.rs` rots every location of one record (a store that refuses
  on damage), and `aimed_rot.rs` rots the entry of a chosen vote, of a
  learned record or of a sealed state and orders its crashes, so that a
  repair probe waits for a stopped leader (rule 8 of the controller), a
  fresh leader heals a faulty chosen slot, every node holds a faulty slot
  at once (the helix: a faulty vote or a faulty learned record makes a slot
  faulty), and a node boots with no floor and takes its sealed state from
  a peer.
  Each leader feedback is checked: the configuration in force and the last
  prior configuration are the `members` or `next` of the declared shard of
  the nodes, so the fault engine protects them. `recorded.rs` holds the
  wrappers that call the `Recorder` (at a boot, the votes and the records
  that the disk reports damaged, the reports of the feedback of nodes and
  matchmakers, and the successor that a matchmaker writes: the matchmaker
  set in force moves on it); `agreement.rs` judges each store against moonpool's
  fault engine from those wrappers: a store that refuses on damage (at its
  open or a scrub) while the engine counts its copy as kept in a declared
  shard that names its machine turns the seed red, and so does a node store
  that opens with a damaged record that the disk view of the engine shows
  clean; each open of a store with every record while the disk view of the
  engine priced its whole copy lost is counted (`Event::PricedTooHigh`,
  printed by `nightly run`); `disks.rs` formats the stores of
  paros-journal-moonpool on the simulated disk, once at the first boot of a
  task, and knows which disks a wipe made blank and which tasks lost their
  state to damage. A store error that
  `paros_journal_moonpool::storage::is_damage` (evidence of damage: rot, a
  misdirected or phantom write, a latent sector error) loses the state of
  the node: it never runs again under its id (`Event::Damaged`), as a wiped
  node. A matchmaker store that refuses on damage loses the matchmaker as a
  wipe does. The node stores declare each entry as a record of the shard of
  the nodes (`record!` in moonpool-journal), so the fault engine places
  damage only where each entry keeps a majority of clean copies. Any
  other refusal (a broken rule of the store) fails the seed, and any other
  store error is `Stop::Disk`. The network is paros-journal-moonpool on
  moonpool-rpc: one runtime for each task (at the task's `ip:port`) and one
  for each connection of the workload. The only module that knows a paros
  crate.
- `src/under_test/journals.rs`: several journals of `paros-journal` on the
  same machines (`ParosJournals`), each with its own tasks, stores, ports,
  shards and events. One `JournalWorkload` drives them at the same time, with
  clients, an operator and a quiet tail for each one; a journal of the run
  that the workload does not judge is red. State of the program that belongs
  to one journal goes through `event::of_journal`.
- `tests/paros_journal.rs`: the journal at each level (calm, reboot,
  messages, cuts, long down, wipe, torn write, rot, top), green on drawn
  topologies, with every kind of answer, a started move, a retirement, a
  started and a finished handover of the matchmakers, and a `shard!` move
  that starts and ends; at the calm level every kind of
  recorded event; at the reboot level a fault that the fault engine
  refused, and a leader that fills the orphan vote that a member reports on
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
  judge of votes, and at the reboot level the planted stale accept that answers turns
  red in the judge of votes, at the send. The three planted breaks of a
  change (`under_test::planted`: a move that never ends, a retirement that
  waits for its check for ever, a handover left half done) each turn red
  in the judge of the quiet tail. The two planted breaks of a writer rule
  turn red in the judge of the writers: a re-send under a new id where the
  write lands twice, two requests in flight on the wire (the network of
  the handle records each request, `under_test/writers.rs`). Two journals on
  the same machines are green at the top level; a break of the second one
  turns only its judges red. These campaigns run in the
  `journal-sim` job of CI, in the `campaigns` profile (release, with debug
  assertions and overflow checks on); the `test` job leaves them out.
- `tests/must_reach.rs`: the list names real marks (each message is in a
  source, each count is a kind of journal-sim), every probe of
  paros-journal is on it, `README.md` holds the same list, and no mark is
  listed twice (the campaign asks moonpool for each listed mark by its
  whole message).
- `tests/judges.rs`: each judge on hand-written histories: the correct one
  is green, and each planted break is red at its event, also when the broken
  history is the first or the second journal of a run whose other journal is
  correct (`assert_red` checks it for every break).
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

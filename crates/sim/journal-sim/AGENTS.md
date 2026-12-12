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
- `src/judge.rs` and `src/judge/`: the four judges (chain, fresh reads,
  fence, votes; votes also turns red on any event of a wiped acceptor).
  Pure state machines over the stream.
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
  matchmaker pool, when the swarm turns it on (swarm ids 4 and 6; id 5 is
  free). It books no node that it saw as a member or that voted. It never
  retires a node: every seed runs one or two journal controllers, and they
  retire the nodes that left (Pierre, 2026-12-12). Swarm id 7 turns wipes on
  from the wipe level; such a seed only hands the matchmakers over. Steer:
  every seed of the reboot level moves (the attrition
  aims at moves), and a seed that truncates also writes. A
  handover is a compare-and-set on the generation that it read. The quiet
  tail waits until the last reads answer, the journal healed from each
  wipe, no move and no handover runs, and each node that left is settled:
  it retired, or it forgot that it was named and is a spare again, and then
  the tail books it and the move must end.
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
  observed. The registry keeps only what a judge reads.
- `src/system.rs`, `src/campaign.rs`: what a system under test gives, and
  the run of many seeds at one level.
- `src/under_test.rs` and `src/under_test/`: the system under test, one
  journal of `paros-journal` (2F + 1 nodes, 0 to 3 spare nodes, 2M + 1
  matchmakers and 0 to 2 spare matchmakers, drawn), run by the runner, with a handle as the client.
  Every network is `Framed`: a packet larger than the frame of the runtime
  (`PacketTooLarge`) fails the seed. A
  node that retired is never started again in its iteration (`Retired`). A seed that wipes
  disks (`workload::wipes_on`, from the wipe level) also runs one or two journal
  controllers, has a spare node at least, keeps the matchmakers in the first process
  (`Shape::kept`, `Placement::split`), and publishes a `KillPolicy` judged on
  the live state, with no budget: moonpool wipes only a process with no
  matchmaker, whose loss leaves each configuration that the journal declares
  a majority of nodes that are not lost, and a fresh spare elsewhere for each
  lost member of the newest configuration (the shard gate is the second
  guard). The quiet tail waits until no wiped node is a member, or no fresh
  spare is left (`System::wipes`). A node of a wiped process (moonpool's `WipeLedger`) gets a blank disk, records
  `Event::Wiped` once and never runs again; `ParosJournal::rebooking_wiped` is the planted
  break that formats it again under its old id, and `ParosJournal::past_the_edge` the
  planted break that lets the kill policy go one node past a majority. `recorded.rs` holds the
  wrappers that call the `Recorder`; `disks.rs` formats the stores of
  paros-journal-moonpool on the simulated disk, once at the first boot of a
  task, and knows which disks a wipe made blank. The network is paros-journal-moonpool on
  moonpool-rpc: one runtime for each task (at the task's `ip:port`) and one
  for each connection of the workload. The only module that knows a paros
  crate.
- `tests/paros_journal.rs`: the journal at each level without storage
  faults (calm, reboot, messages, cuts, long down, wipe), green on drawn
  topologies, with every kind of answer, a started move, a retirement, a
  started and a finished handover of the matchmakers, and a `shard!` move
  that starts and ends; at the calm level every kind of
  recorded event; at the reboot level an attrition strike on a moving
  shard, and a leader that fills the orphan vote that a member reports on
  its beat ack (#1709 (orphan vote blocks reads)); at the wipe level a
  wiped node, and the quiet tail waits until the configuration in force
  names no wiped node (the heal), and a seed loses more than one process.
  The planted break of a wiped node that comes back under its id turns red
  in the judge of votes, and the planted break one node past the edge
  turns a seed red. These campaigns run in the `journal-sim` job of CI,
  in the `campaigns` profile (release, with debug assertions and overflow
  checks on); the `test` job leaves them out.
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

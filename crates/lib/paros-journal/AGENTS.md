# paros-journal

The journal as a library (stage 1 of the journal plan:
<https://claude.ai/artifact/MwHhXTvf22h5sRTFfnHhZS>, tab "Stage 1: the
journal"). Layer 2 of `scripts/layers.sh`: pure, no runtime, no I/O. The
one crate outside the workspace is `moonpool-buggify` (`FAULT_MARKS` of
`scripts/layers.sh`): its `hint!` marks name the moments where a simulation
may crash a task, and its `shard!` declarations name the holders of the
data; both do nothing outside a simulation. With the `assertions` feature
(on by default) it also uses `moonpool-assertions`, for observation only.

- `src/probe.rs` → `probe!(reachable, "paros-journal: ...")`: the
  must-reach marks. Each answer and refusal that a node sends
  (`mark_answer` in `task/node.rs`), each step of a matchmaker handover
  (`mark_step` in `task/node/handover.rs`), each decision of the controller
  (`mark_decision` in `task/controller.rs`), a node that refuses a blank
  storage, a write applied across a move. journal-sim's must-reach list
  names each one, and its night fails when no seed reached one: a new
  probe goes on that list in the same pull request (the test
  `tests/must_reach.rs` of journal-sim fails without it). An answer that
  no run can reach gets no probe, and its match arm says why.

- `src/config.rs` → `JournalConfig` (the id, the address of each task, the
  first configuration `members`, the `Tunables`, with the write limits
  `write_records` and `write_bytes` and `Tunables::fits`), `Role`,
  `Address`; `core_limits` gives the core a page budget of one write;
  `node_config` and `matchmaker_config` give the configuration of the core.
  The nodes are the pool; a node outside `members` is a spare. The
  matchmakers are the matchmaker pool; one outside `matchmaker_members` is a
  spare matchmaker (fresh, unformatted storage: it boots inactive).
- `src/ports.rs` → the four traits: `Storage` (one trait for the shapes of
  storage, `Image` + `Write`), `Network` (`receive` is cancel safe),
  `Clock`, `Random`. No `Send` bound: a future is `Send` when the program's
  types are. `Network::host` has no default, so a wrapper must forward it
  (a lost `host` makes `shard!` name addresses that a simulation does not
  know, and it protects nothing).
- `src/wire.rs` → `Packet` (the ten calls, the last the feedback to a controller), `Feedback`, `ClientCall`, `ClientAnswer`,
  and for the operator `Members` (with the matchmaker set in force),
  `ChangeRefusal`, `RetireWait`.
- `src/shard.rs` → the two shards of a journal (its nodes, its
  matchmakers), `replication`, `declare_first`, and `nodes_intact`: a node whose stores loaded tells
  moonpool that its copy of the shard is whole again (a matchmaker store
  takes no storage fault, so its copy is never lost). The leader declares the
  configurations in force after each batch when they changed: `next` while
  a configuration before them is in force (a move), none once the garbage
  collection is effective. The leader, or a node that runs a handover,
  declares the matchmaker set: `next` = the target while a handover runs.
  Each active matchmaker declares the nodes too, in its own name: a
  majority of each configuration of its registry (at or above its GC
  watermark), before the answers of a batch leave. A stale campaign
  registers its belief there, and no leader knows it. Each matchmaker also
  declares the registry of each bootstrap it holds, before it answers the
  bootstrap, so every member of a chosen set declared first. A stopped
  matchmaker declares its frozen registry until it learns a successor set
  that it is not a member of; a matchmaker that then holds nothing
  withdraws its view (`withdraw_registry`, moonpool `shard!(.., withdraw)`).
  The pure `plan` of `task/matchmaker.rs` decides, and its unit tests walk
  a handover, a later bootstrap and a reboot.
- `src/task.rs` + `src/task/` → `run_node`, `run_matchmaker` and
  `run_controller`: one plain loop each. A node storage loads as
  `Option<Image>`: `None` (no identity mark: wiped, or never formatted)
  and a mark of another node or journal are `TaskError::Blank` and
  `TaskError::NotItsStorage`, so a wiped node never runs under its old id.
  Nodes and matchmakers answer `Packet::AskFeedback` with their feedback.
  A node takes only the first copy of a client call (by sender and call
  id, remembered for `pending_ticks`, `Node::take_once`): the network may
  repeat a packet. A later copy changes no record (a truncate names the
  end its caller saw, `seen`), but it can apply after a refusal of the
  first one (L25 of `docs/architecture/12-known-limits-v1.md`).
  The node and matchmaker loops: take one input, step, persist the batch,
  `hint!`, send, answer, advance. Inputs wait while a batch is in flight.
  The beat re-sends the open rounds with a wait that doubles at each
  re-send and halves at each decision (`task/node/resend.rs`,
  `Tunables::resend_max_ticks` beats at most): a re-send on every beat
  costs each acceptor a durable vote per round, and on a slow disk the
  votes come slower than the re-sends, so no round ends. A
  controller's `Republish` makes the leader send the set in force to a
  matchmaker of it that missed the publication (rule 15).
  `task/controller.rs` → the journal controller (it persists nothing):
  each beat it asks every task, evaluates `paros_controller::evaluate`
  once, and carries an order as a `Reconfigure` to the leader or a
  `Retire` to the node. Its spares are `JournalConfig::spares` minus every
  node that a feedback showed in a configuration (a never-member spare
  hears the floor like a node that left, so only that memory keeps rule 6
  from retiring it), minus checked retirements, minus the spares of a
  reconfiguration refused as `Retired` (else it sends that order at every
  beat). Each run draws the id of its first call (`first_call`, from the
  `Random` it takes): a late answer to an order of an earlier run at the
  same address must not match an order of this run. `task/node/handover.rs`
  → the handover of the matchmaker set at a node: the
  `MatchmakerReconfigurer` with no disk (a new run id for each run of the
  task, carried in its decree ballots), started only on an order of the
  operator or of the controller (rules 3a, 3b), the republish of a set
  that the controller orders (rule 15), the relay of `Chosen` to a
  matchmaker that missed it. A node never starts or finishes a handover
  on its own: a GC `Frozen` answer waits for the controller.
- `src/handle.rs` → `Handle` (write, read, set_leader, truncate; members,
  reconfigure, retire, hand_over_matchmakers), its `Receiver`, `Written`, `Page`, `CallError`. A
  call that left for a node and got no answer is `Unknown` and is never sent
  again by the handle. `reconfigure` is a compare-and-set on the `since` of
  the configuration in force; `retire` goes to the node itself, which
  retires on the floor that a leader's beat carried (`may_retire_heard`),
  and `run_node` then returns `Ok(())`. `Written` and `Page` come from
  `paros-journal-port`; `Handle` implements its trait `Journal` (the four
  calls, `to_port` maps `CallError`: the refusals of the calls of an
  operator, which the four calls never get, become `Unexpected`).
- `src/race.rs` → `first` (the first of two futures) and `Mailbox` (one
  answer for one waiting call), std only.
- `examples/journal.rs` → the one example, run by the `checks` job: the
  story, each call with what it asserts. `examples/common/` holds the rest:
  the four traits in memory (`disks.rs`, `wire.rs`, `clock.rs`), a small
  executor (`executor.rs`, the crate has no runtime) and `machines.rs`,
  which runs the tasks, loses a disk and brings a machine back. Its last step
  wipes the disk of node 2, shows `run_node` refuse the blank disk, runs
  the machine again as spare node 5, and lets the controller move the
  journal onto it.

Rules: the root `AGENTS.md`. Never the word "replica" for a task of the
journal: the library gives tasks, named by their consensus role. Not in
this version: a cursor, many writers, paros-host.

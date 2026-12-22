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
  must-reach marks. Each answer and refusal that a node sends to a read
  or an operator call (`mark_answer` in `task/node.rs`), each outcome
  that a client hears for a request (`mark_outcome` in `handle.rs`), each
  step of the request path (a leader proposes a batch, a node gives one
  back, a batcher sends, follows a hint or moves on after a re-send, a
  batcher or a client drops a repeated copy or refusal, an unbatcher
  scatters, a client sends a request again), each step of a matchmaker handover
  (`mark_step` in `task/controller/handover.rs`), each decision of the controller
  (`mark_decision` in `task/controller.rs`), a node that refuses a blank
  storage, a write applied across a move. journal-sim's must-reach list
  names each one, and its night fails when no seed reached one: a new
  probe goes on that list in the same pull request (the test
  `crates/sim/journal-sim/tests/must_reach.rs` fails without it). An answer that
  no run can reach gets no probe, and its match arm says why.

- `src/config.rs` → `JournalConfig` (the id, the address of each task, the
  first configuration `members`, the `Tunables`, with the write limits
  `write_records` and `write_bytes` and `Tunables::fits`, the batch
  limit `batch_requests` and `Tunables::fits_batch`, the re-send delay
  `resend`, the storage time limit `storage_timeout`), `batchers` and
  `unbatchers` (either may be empty), `Role`,
  `Address` (`to_client`/`from_client`: the bytes that a request carries
  for its reply); `writer_mode` (`WriterMode` of the core, fixed when the
  journal is created, `Single` by default; `node_config` gives it to the
  core; with many writers `Handle::append` writes at the next position); `Replication` (`JournalConfig::replication`: `Single` when the
  first configuration names one node, else `Replicated`; a node refuses
  every move of a single journal and a move of a replicated one to fewer
  than `Replication::LEAST` nodes, `ChangeRefusal::Replication`);
  `core_limits` gives the core a page budget of one write, and a page of
  the client table of at most one write's worth of rows (`TABLE_ROW_BYTES`);
  `Tunables::held_calls` bounds the calls a node remembers, the reads it
  holds and the readers it keeps (past it, `ClientAnswer::Busy`);
  `node_config` and `matchmaker_config` give the configuration of the core.
  The nodes are the pool; a node outside `members` is a spare. The
  matchmakers are the matchmaker pool; one outside `matchmaker_members` is a
  spare matchmaker (fresh, unformatted storage: it boots inactive).
  `config/address_book.rs` → `AddressBook`: where each node is, the nodes of
  the `JournalConfig` and each node learned since from the endpoints of a
  configuration, an announcement, a hint or a call (#1869 (pool refills)).
  Every task and the handle resolve a node through one; never read
  `JournalConfig::nodes` to reach a node.
- `src/ports.rs` → the four traits: `Storage` (one trait for the shapes of
  storage, `Image` + `Write`), `Network` (`receive` is cancel safe),
  `Clock`, `Random`. No `Send` bound: a future is `Send` when the program's
  types are. `Network::host` has no default, so a wrapper must forward it
  (a lost `host` makes `shard!` name addresses that a simulation does not
  know, and it protects nothing).
- `src/wire.rs` → `Packet` (the calls between tasks, a matchmaker request
  with the address of its sender, the feedback to a controller and the
  `Announce` of a node, the request path: `Submit`, `Propose`, `NotLeader`
  with the address of its hint,
  `Results`, `Reply`, and the reads of a handle's reader: `Read` with a
  `PageAsk` per read, answered in `Peer` and `Answer`), `Feedback`,
  `ClientCall` (the operator calls), `ClientAnswer`,
  and for the operator `Members` (with the matchmaker set in force),
  `ChangeRefusal`, `RetireWait`.
- `src/shard.rs` → the shards of a journal, each with the rule
  `Keep::Majority` of each set: its nodes, its matchmakers; and
  `declare_first`. A `shard!` call is the whole truth: the last call
  wins, so each shard has one caller. The leader declares the nodes after
  each batch when its view changed: one set for each configuration in
  force (`sets`), oldest first, the one it leads with last. A node that
  starts a move declares the same sets and the target last, before the
  registration leaves. Each call of the nodes carries as its `epoch` the
  ballot its node won a Phase 1 at (never a campaign's fresh round), so
  the simulation drops the call of a deposed leader that does not know it
  yet (`declare_nodes`). The `Ledger` lives for one run
  (`moonpool_buggify::run`). Each node declares each configuration that it registers (a
  campaign, a move) in a shard of its own (`registration`, one for each
  node and configuration), which ends once a garbage-collection floor
  above the highest ballot that registered it is effective: a floor that
  any node knows ends every registration below it, whoever declared it
  (`pass_floor`, `Ledger`). It also ends once every matchmaker refuses the
  registration, and a node then opens no new one. The shard is needed, since a later leader that never heard the
  registration replaces the shard of the nodes. The caller that books a
  move (`Handle::reconfigure`, the controller's `Configure` order)
  declares the target first (`booking`, one for each fence and target,
  `Bookings`), unless no node can start a move onto it (`may_start`, the
  configuration bound to the fence): it ends at the answer that the move
  started or a `Replication` or `Unchanged` refusal (`settles_booking`;
  every node that passes the fence gives that refusal), or once a later
  fence passes it (the next `members()` read of the handle that finds a
  later configuration in force, a leader bound to a later configuration
  in the controller's view), also a booking of an earlier run at the same
  address, or once the node of the fence promised a ballot above it, its
  own or that of another node (`Bookings::end_passed_by_owner`): only a
  leader bound to the fence, that node at that ballot, starts the move.
  The `Ledger` orders the calls of the caller and of the node on a booking
  shard. A caller books only a call fenced by the latest fence it read,
  and the controller sends no call fenced below a fence it read. Each matchmaker set has a shard of its own,
  under its generation, which keeps a quorum of the set. The owner of the
  matchmaker set (a journal controller) declares it once its decree chose
  a set: the members of the new set that hold the bootstrap (with the old
  set until a quorum of the new set serves: the durable knower), then
  every member. Every controller declares the set in force once each of
  its members serves it, and ends the bookings and set shards below it,
  and ends them again for each replaced generation that a matchmaker
  reported since (a restarted controller may book a replaced set again,
  then go down).
  The owner books a quorum of each target and a quorum of it among the
  members that took its bootstrap (`shard::book_owner`). The owner also declares the matchmaker pool, as
  many clean copies as the set has members, so a lost member has a spare.
  A handle books the pool for a handover that it asks
  (`shard::HandOverBookings`), and drops from the pool a node that it asks
  to retire, before the call leaves (`shard::asked_to_retire`): the call can
  reach the node after it left the configuration, and the node then retires.
- `src/task.rs` + `src/task/` → `run_node`, `run_matchmaker`,
  `run_controller`, `run_batcher` and `run_unbatcher`: one plain loop each.
  A node proposes each `Propose` batch as one slot (a batch above the
  limits is dropped: a correct sender never makes one), gives it back as
  `NotLeader` when it does not lead, and sends the results of each slot
  that its colocated replica answers to an unbatcher, or each `Reply` to
  its client. `task/batcher.rs` holds one lane of the core `Batcher`,
  flushes it at `batch_requests` or at its beat, follows hints, holds a
  refused batch until its next beat, and sends a copy to every node when
  a client sends again a request that it already sent (D9 of
  `docs/design/paper-departures.md`). It then asks the matchmakers too,
  and learns from their feedback where the members are. A handle numbers the copies of a
  request from 1 (`Packet::Submit`), and an older copy may come late,
  so the batcher keeps where each request is and the highest copy number
  it took: it drops a copy that it holds or whose number is not above the
  highest, and a refusal (`NotLeader` names its node) counts only for the
  requests it sent to that node and still waits for. A handle with no
  batcher sends a resend to every node, and so does the first copy of
  one request after one that ended with no reply (`Inner::silent`; a batcher
  gets it as copy 2, and asks every node on a first copy above 1); it otherwise follows only the
  refusal of the node it sent its last copy to.
  `task/unbatcher.rs` scatters. Neither keeps anything on disk. A node storage loads as
  `Option<Image>`: `None` (no identity mark: wiped, or never formatted)
  and a mark of another node or journal are `TaskError::Blank` and
  `TaskError::NotItsStorage`, so a wiped node never runs under its old id.
  Nodes and matchmakers answer `Packet::AskFeedback` with their feedback;
  `run_lost_node` answers it with `Feedback::Lost` for a node whose store
  is lost.
  A node takes only the first copy of a client call (by sender and call
  id, remembered for `pending_ticks`, `Node::take_once`). The network
  delivers a packet at most once and a handle never reuses a call id, so
  this is defence in depth. A later copy changes no record (a truncate names the
  end its caller saw, `seen`), but it can apply after a refusal of the
  first one (L25 of `docs/design/known-limits.md`).
  Each I/O of the storage of a node or a matchmaker has the time limit
  `Tunables::storage_timeout`, which the storage applies (the `Storage`
  port; paros-journal-moonpool's `Bounded`): past it the I/O fails with
  `TimedOut`, a failure of the device, so a hung disk stops the task. The
  limit is per I/O, never per call: a load scans the whole store.
  The node and matchmaker loops: take one input, step, persist the batch,
  `hint!`, send, answer, advance. Inputs wait while a batch is in flight.
  A node also takes the packets that already wait behind its input, up
  to `TAKE_AT_ONCE`, before it persists: one persist then covers the peer
  messages and batches among them (a group commit, `Node::take_waiting`).
  Any other packet answers from the node's state at once, so the node
  first persists what it took before it.
  The beat re-sends no `Accept`: a round that stalls for an election
  timeout heals by a new round of the leader (`node/recover.rs` of
  paros-consensus). A
  controller's `Publish` tells a node the matchmaker set in force (item M3).
  `task/controller.rs` → the journal controller (it persists nothing),
  at an address of `JournalConfig::controllers`, with an id that is no node
  id (a matchmaker answers it at that address): each beat it asks every
  task, evaluates `paros_controller::evaluate` once, and carries an order as
  a `Reconfigure` (booked first, sent only once a Phase-1 quorum of the
  target answered an ask numbered after the booking: an old feedback can
  hide a wiped node, which never runs again) or a `StepDown` to the leader, a `Retire` to the node, a
  `Publish` to a node or a matchmaker, or a handover that it runs itself. Its spares are the nodes of the journal that no
  configuration in force names (a leader's configuration and priors, and
  the belief of a node above the leader's ballot, or at it and bound no
  lower than the leader's configuration: a node that left names itself in
  the configuration it left), minus the nodes a matchmaker
  holds retired, minus checked retirements and lost stores, minus the nodes
  that a reconfiguration refused as `Retired` added (else it sends that
  order at every beat). A node that left is a spare again (departure M3). Each run draws the id of its first call (`first_call`, from the
  `Random` it takes): a late answer to an order of an earlier run at the
  same address must not match an order of this run. `task/controller/handover.rs`
  → the owner of the matchmaker set (#1766): the `MatchmakerReconfigurer`
  with no disk (a new run id for each run of the controller, carried in its
  decree ballots), started on the operator's `HandOver` call or on items M1
  and M2 of the rules, its re-sends and give-ups, the `Chosen` of item M3,
  and the matchmaker shard. `task/controller/owners.rs` → its acceptance
  tests on matchmaker cores in memory: two controllers at once, a controller
  that stops after each step of a handover and another one or its next run
  that ends it. `task/node/handover.rs` → a node never starts, finishes or
  publishes a handover: a GC `Frozen` answer waits, and a `Publish` of a
  controller teaches it the set in force.
- `src/handle.rs` → `Handle` (write, append, read, set_leader, truncate; members,
  reconfigure, retire, hand_over_matchmakers, which goes to the controllers), its `Receiver`, `Written`, `Page`, `CallError`. A
  write, a set leader and a truncate are requests of the client table: the
  handle speaks as a pseudonym (a `ClientId` drawn at random, one request
  in flight, ids that count up), sends the request to a batcher drawn at
  random or to the node it believes leads, and sends the same request
  again after `resend` with no reply; it answers `Unknown` only at the
  call timeout. `write_ticket` and `append_ticket` give a `Ticket` of a
  write (a many-writer journal takes a write under the unset uuid at its
  next position whatever position it names, so its resend needs one):
  after `Unknown` the caller waits on it again, the same request goes out
  under the same client and id, and the pseudonym stays taken until the
  last clone of the ticket drops. A read runs the core `Reader` in the handle (named by a
  `ReaderId` drawn at random, ticked by the clock, once per journal tick, at the start of each try
  and while a read waits): a node keeps the address of each reader that asked it and the
  page of each held read, and answers the page under the read's token;
  with no page within one read window the handle reads again at the
  next node, and asks the matchmakers where the members are, as it does
  when it resends a request and when a call times out. An operator call that got no answer is `Unknown` and is
  never sent again by the handle. `reconfigure` is a compare-and-set on the `since` of
  the configuration in force; `retire` goes to the node itself, which
  retires on the floor that a leader's beat carried (`may_retire_heard`),
  and `run_node` then returns `Ok(())`. `Written` and `Page` come from
  `paros-journal-port`; `Handle` implements its trait `Journal` (the four
  calls, `to_port` maps `CallError`: the refusals of the calls of an
  operator, which the four calls never get, become `Unexpected`).
- `src/race.rs` → `first` (the first of two futures) and `Mailbox` (one
  answer for one waiting call), std only.
- `examples/many_writers.rs` → a journal of many writers: two handles
  append at once, and a ticket waited on two times lands once. Run by the
  `checks` job.
- `examples/journal.rs` → the main example, run by the `checks` job: the
  story, each call with what it asserts. `examples/common/` holds the rest:
  the four traits in memory (`disks.rs`, `wire.rs`, `clock.rs`), a small
  executor (`executor.rs`, the crate has no runtime) and `machines.rs`,
  which runs the tasks, loses a disk and brings a machine back. Its last step
  wipes the disk of node 2, shows `run_node` refuse the blank disk, runs
  the machine again as spare node 5, and lets the controller move the
  journal onto it.

Rules: the root `AGENTS.md`. Never the word "replica" for a task of the
journal: the library gives tasks, named by their consensus role. Not in
this version: a cursor, paros-host.

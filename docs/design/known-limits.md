# Known limits

What the code on `main` does not do, as a numbered list. An entry says what the code does,
and what would decide the point later. A design text that leaves a point open names its entry
here. Numbers are never used again: L1, L3 to L14, L16, L18, L22, L23 and L28 are gone.

## The consensus core

- **L2. TLC traces are not replayed on the core as a conformance run.** The check goes the
  other way: each walk of `consensus-sim` is checked against its TLA+ model with TLC
  (`tests/traces.rs`), and each trace that TLC finds in a model becomes a red unit test before
  the fix.
- **L17. The size rules of a matchmaker set are rules of the caller, with no check.** "Only a
  resize record changes the size" and "a resize waits for the handover" (`consensus-overview.md`) need a control journal that records the size. The core proposes the
  target that the caller names and does not check a size. The TLA+ check of the resize rule
  (`resize_during` of `specs/tla/handover/`, at commit `6f74c3e` of main) left the tree with
  the register and the size of that model (#1669 (models judge the code)). It comes back with
  the caller that records the size.
- **L32. The pair rule does not avoid a pair it knows is dead.** The paper draws the proxy of
  each `Phase2a` at random (SRSM §3.1), and frankenpaxos counts the proxy round robin and draws
  the column at random; neither avoids a dead proxy or a dead column. paros derives the pair from the slot
  and the round (`AcceptorConfig::column_of`, #1787 (Compartmentalized C1), Pierre's choice
  "shift by round", 2026-12-15). With one acceptor or one proxy down for good, within `f`,
  about one slot in `cols` (or in `p`) of each round lands on it. Each such slot heals only by
  a new round: a learner's `Recover`, or the leader's own clock, one election timeout later
  (`node/recover.rs`). Every slot ends (`specs/tla/grid-recover/`), but the leader campaigns
  again often and refuses writes during each campaign. Each campaign also starts the GC tally
  again (`node/gc.rs`), so a floor becomes effective, and a node retires, later. The pairs walk one step per round only
  while one leader campaigns again; a round that jumps (a refusal raises the round floor) can
  land on the same dead pair again. A rule that skips a pair the leader
  knows is dead is a change to the paper and needs a TLA+ check and Pierre's go.

## The journal controller

- **L15. No walk makes the thresholds of the controller matter** (`journal-controller.md`). The walk of the
  controller reads every party at each tick, so `max_age` and `silent_windows` heal every seed
  whatever their values; v1 uses `max_age: 4` and `silent_windows: 2`, and the caller chooses
  its `Policy`. A walk where feedback arrives late in the quiet phase is not built. #1421 (the
  cell runs the controller of each journal) decides it.

## The journal library

- **L21. Two packets of the journal have no byte limit** (#1708 (packet above the frame
  limit)). The data path is bounded since 2026-12-12: write limits, a `TooLarge` refusal, pages
  of one write and a frame sized from them. Two packets still carry data that only the
  garbage collection bounds: the registry that a handover of the matchmakers hands over
  (`ReconfigureOutcome::Stopped`, `ReconfigurePurpose::Bootstrap`), and the earlier
  configurations of the leader feedback (`LeaderFeedback::prior`). Both hold every
  registration above the GC watermark, so a long run of campaigns with no leader that makes
  its floor effective can grow them past one frame. The adapter then refuses the packet
  (`PacketTooLarge`) and journal-sim fails the seed. A frame of 10 MB holds tens of thousands
  of registrations. Also, a journal that restarts with lower write limits can hold a write
  above them; nothing checks it. A page of the handover transfer, like the registry pages of
  matchmaking, is a change of the handover protocol: it needs a TLA+ check and Pierre's go.
- **L24. journal-sim does not see a stale accept that is never answered** (Pierre's choice
  of 2026-12-12, "Judge what leaves"). The judge of votes of journal-sim allows a record below
  the promise in three cases, each tied to one slot and one ballot: a catch-up (another
  acceptor holds the same value there), a rewrite of a vote the acceptor holds (a scrub), and
  the write-back of a record that its disk reported damaged at boot. It turns red when an
  acceptor sends a vote that it wrote below its promise. A late accept below the promise, of a
  value that a peer holds at that slot and ballot, that the acceptor writes and never answers,
  looks like a catch-up and stays green. It adds no vote to a majority, so it cannot make a
  second value chosen: a later leader meets the majority that chose, and its higher vote. The
  judge reads only what the acceptor writes and sends; it does not ask the node why it wrote.
- **L25. A node takes each operator call once only while it remembers it** (#1731 (a repeated
  Truncate trims an acknowledged block)). The network may repeat a packet, so a node takes only
  the first copy of an operator call (by sender and call id) and drops the others. The
  `PreRead`s and `Read`s of a handle's reader are not deduplicated: a repeated one asks again,
  and a served read whose page was already answered finds no page to answer. It
  remembers a call for `pending_ticks`, as long as it keeps a call that waits, and a restart
  forgets it. A copy that comes after that time is a compare-and-set (a reconfigure on its
  `since`, a step down on its ballot), so it changes nothing that its caller did not ask; but
  the copy can apply after the node answered the first one with a refusal, so the caller can see
  a refusal of a call that took effect. A sender that restarts at the same address draws the
  first id of its calls at random (the journal controller since #1729 (controller across
  restarts), the handle since the fresh review C5 of the stage 1 close-out). A write, a set
  leader and a truncate are not such calls: they are requests of the client table, which runs
  each request once and answers every copy, however late, with the outcome of its first run (the
  judge `once` of journal-sim).
- **L26. A matchmaker of an old set may never learn its successor** (found by the quiet-tail
  judge of journal-sim, C1 of the stage 1 close-out, 2026-12-12). **Closed** on 2026-12-14
  (#1769 (the controller runs the handover)): a handover publishes the chosen set to a quorum
  of the old set and a quorum of the new one, and item M3 of
  `paros-controller` tells each other party that missed it: a member of the old set that
  froze with no known successor, a member of the set in force that reports an older set, and a
  node that believes one. A member of the set in force that lost its store cannot activate on
  that (it holds no bootstrap of the set), and item M2 hands the set over off it, or to itself
  when no spare answers. The quiet-tail judge of journal-sim now judges the members of the set
  before the set in force too.
- **L27. Bounds of the moonpool adapter and of a node's memory** (fresh review C5 of the stage 1
  close-out, 2026-12-12). These bounds are known and not checked at the call:
  - A node remembers each client call that it took, and each call that waits, for
    `pending_ticks` (L25), with no limit on their count: a client that sends many call ids grows
    the memory of the node by its call rate times `pending_ticks`.
  - The mailbox of a task in paros-journal-moonpool holds at most `MAILBOX_PACKETS` packets and
    `MAILBOX_FRAMES` frames of bytes (an empty mailbox always takes one packet). A packet beyond
    either bound is dropped, as a lost packet is.
  - A moonpool-journal batch holds at most 65,535 writes. A matchmaker installs a registry
    in one batch, so a registry above about 65,000 registrations is refused at every load, and
    the matchmaker stops. L21 stops the run before: such a registry does not fit one frame.
  - The metainfo of a node store (its configuration and its sealed state) must fit one
    metainfo block of moonpool-journal (about 4 KB). A pool of about a hundred nodes with large
    ids does not fit, and the node does not format.
  - `rpc_config` gives the frame of one journal. Every runtime that carries a task of the
    journal must use it: a runtime with a smaller frame drops a large packet with no error at
    the sender.
- **L29. The scope of the journal library, stage 1** (the plan of the stage 1 close-out, agreed
  by Pierre on 2026-12-12). These limits are choices, not faults. Each one is lifted only for a
  user that needs it: parosd is their user. (Many writers, the first one, was lifted by #1837
  (many writers in paros-journal and journal-sim).)
  - **A majority only.** Each configuration of nodes and each matchmaker set uses majority
    quorums (`QuorumSystem::Majority`). The core builds grids, but the journal and its
    controller do not use them. So the holds of rules 11 and 13 of `paros-controller` (a
    spare outside a pool, and a new configuration that loses a column) never fire in this
    journal: it has one pool for every node, and only majorities.
  - **A lost matchmaker store is not healed under its id.** A wiped node never runs again
    under its id, and the controller moves the journal onto a spare. A matchmaker store with
    no identity mark refuses every bootstrap, so it never serves again under its id, and item
    M2 of `paros-controller` replaces it with a spare. The machine of a lost matchmaker comes
    back with no matchmaker on it: the pool of a `JournalConfig` is fixed, so it never joins
    again as a new spare under a new id. journal-sim wipes and damages matchmakers (#1770
    (matchmaker faults in journal-sim)); its fault engine never takes more matchmakers than
    the spares can replace (the matchmaker pool shard of `paros_journal::shard`).
  - **The owner keeps the whole target of its handover.** The owner keeps nothing on disk, and
    a later owner that meets a chosen set only sends `Chosen`: no party can bootstrap a member
    of a chosen set again once the owner that held the bootstrap is gone (#1841 (a later owner
    cannot bootstrap a chosen set again)). So the owner books every member of its target from
    its first request until it declares the chosen set with the members that hold the
    bootstrap (`shard::book_matchmaker_target`). After that declaration the engine keeps a
    majority of those holders, and may take a target member that holds no bootstrap or whose
    acknowledgement the owner never got. So journal-sim does not take a member of the target
    before the holders are known, and the case of rule 6 where a handover ends after such a
    member lost its store is not reached there until #1841 lands.
  - **One journal for each set of tasks.** A `JournalConfig` names one `JournalId`, and each
    task (a node, a matchmaker, a controller) serves that journal alone. A runtime of
    paros-journal-moonpool can carry the tasks of many journals, each at its own address. A
    service that holds many journals on one machine (parosd) adds its own key above this.
  - **Formats of version 0.** The packets carry the types of `paros-consensus` in `postcard`
    over their `serde` derives, inside one protobuf envelope, and the stores of
    paros-journal-moonpool keep the layout of today. Nothing reads an older format: a change
    of a type of the core changes the bytes on the wire and on the disk. The formats freeze
    with parosd.
  - **The simulation only.** paros-journal-moonpool runs only under moonpool-sim, and
    journal-sim judges the two crates there; the example of paros-journal runs in one process
    on its own executor. moonpool comes from one git commit until it publishes, so neither
    crate publishes, and stage 1 ends with no release (Pierre, 2026-12-12). The endpoints of
    the network are public: there is no tenant and no token.
- **L30. What the journal declares to the simulation** (#1764 (adopt the fault engine); Pierre
  chose on 2026-12-14 that the leader alone declares the nodes). The fault engine of moonpool
  protects only what the journal declares with `shard!` (`paros_journal::shard`). Each node
  declares each configuration that it registers at the matchmakers (a campaign, a move) in a
  shard of its own, and ends it once a garbage-collection floor above the highest ballot that
  registered it is effective: a registration can reach only some matchmakers, and a later
  leader whose campaign met none of them never declares it, while every later campaign that
  meets one of them needs a majority of it (#1803 (keep a started move protected)). A stale
  campaign (a node outside the configuration in force, with an old stored configuration) can
  register an old configuration above the floor of the leader, so a configuration that the
  leader dropped can be needed again. The caller that books a move (an operator's handle, a
  journal controller) declares the target before the call leaves, because the leader declares
  the move only once the call reaches it, and a target wiped in between is registered with a
  lost majority. A journal controller chooses the target from feedback that can be older than
  a wipe, so it sends the call only once a Phase-1 quorum of the target answered an ask sent
  after the booking. Six gaps stay:
  - Only the node that registered a configuration ends its shard, from what it remembers. A
    node that restarts forgets its registrations, so their shards stay declared until it
    registers the same configuration again, and a node that retired or lost its disk never
    ends them. The simulation then keeps a majority of each one, also once a floor passed it:
    this protects more than the journal needs, never less, and the engine admits fewer faults
    on those hosts for the rest of the run.
  - A registration shard has no records, so a call that adds a host counts it as a copy. A
    host that a wipe hit before that call counts as a whole copy. A booking has no records
    either: a controller's booking whose target holds a host wiped before it counts that host,
    so until its leader declares the move the engine may take one of the hosts that answered
    the proof more than the target can lose. A host whose wipe is
    decided but not landed at the call counts as lost, and stays lost: no later call adds it.
  - A booking (one shard for each fence and target of a caller) ends at the answer that the
    move started (its leader declared it before the answer left), or once a later fence
    passes it: the next call of the handle, or a leader bound to a later configuration in the
    controller's view. A refusal leaves it declared: it tells the state of one node, and a copy
    of the call that the network repeated (L25) or that an earlier hop left at another node
    can still start the move. A `Replication` refusal is the exception, and it ends the
    booking: every node that passes the `Stale` fence gives the same answer. A booking of a handle that never calls again, or of a controller
    that restarted (it keeps its bookings in memory), stays declared for the rest of the run:
    the engine keeps a majority of its hosts, which are spares or members. A deposed leader
    still bound to the old fence can take a late copy of the call after the booking ended; it
    declares the target in the shard of its registration before it registers it, but a host
    wiped between the end of the booking and that copy has no shard.
  - The last call of a shard wins, so the nodes shard takes only the calls of the highest leader
    ballot that declared it (`admit_leader` in `paros_journal::shard`): a deposed leader that
    does not know it yet declares nothing there. The fence takes only a ballot that won its
    Phase 1, never the fresh round of a campaign. The fence is a value of the simulation thread
    beside its shard book, which `declare_first` clears at the start of a run.
  - A campaign that reconfigures declares its move in the nodes shard. When the campaign never
    wins, that call (the configuration that its leader left, and the target) stands until the
    next leader declares its view.
  - A leader declares at most `OLDER` older prior configurations, each in a shard of its own. A
    leader with more prior configurations leaves the oldest undeclared, and the declared check
    of journal-sim turns the seed red: no seed found one.
- **L31. The client table never forgets a client** (#1792 (batchers, unbatchers and replies in
  paros-journal)). Writes, set leaders and truncates are requests of the client table
  (Compartmentalized Paxos §3.3): the journal state keeps the last request and its outcome for
  each `ClientId` that ever sent one, as the frankenpaxos replica does, and no rule removes an
  entry. A handle speaks as one pseudonym for each request it has in flight at one time and uses
  its pseudonyms again, but each new handle (a restart of its process) draws new ones. So the
  table grows with the handles that ever ran. It lives in the sealed state of each node store and
  in each `TrimmedTo`; no frame or storage bound counts it, and a table larger than a frame stops
  the catch-up of a node that is below the floor. Forgetting a client is a rule that the papers
  do not give (a late copy of a forgotten client's request would run again), so it needs a
  model first.
- **L33. A write sent again after `Unknown` on a many-writer journal** (#1837 (many writers in
  paros-journal and journal-sim)). A many-writer journal
  (`JournalConfig::writer_mode`) does not deduplicate in its log: only the client table runs
  a request once, and the handle's request ends at its call timeout. A caller that sends the
  same records again after `CallError::Unknown` writes them two times when the first call
  lands. The caller must accept that, or read the journal to find its records first.

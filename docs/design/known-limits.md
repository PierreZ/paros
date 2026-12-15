# Known limits

What the code on `main` does not do, as a numbered list. An entry says what the code does,
and what would decide the point later. A design text that leaves a point open names its entry
here. Numbers are never used again: L3 to L14, L16, L18, L22, L23 and L28 are gone.

## The consensus core

- **L1. The effective configuration stays.** A campaign still tallies the highest
  reconfiguration registration of its histories (`Matchmaking::effective`), and the hard state
  keeps it. MMP has no such fact (MMP §4.2: the configuration comes from outside). The
  membership probe is gone; part 2 of #1779 (remove the probe and the effective configuration)
  removes the rest.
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
- **L19. A reconfiguration stalls the leader for one matchmaking and one Phase 1.** The paper
  removes the stall with Phase 1 bypassing (MMP §3.6 and §4.4): a round has a third part
  `(r, id, s)`, and a leader that moves from `s` to `s + 1` sends the new entries straight to
  Phase 2 of `C_new`. v1 does not build it. A round is `(round, node)`. A leader that
  reconfigures drops its open rounds, campaigns at a new ballot with `C_new` and admits no
  write until it leads there (`node/reconfigure.rs`). Safety does not change: a reconfiguration
  is a round change, as §4.3 of the paper has it. #1678 (matchmaking: Phase 1 bypassing)
  decides it, and it starts only with Pierre's go.
- **L20. A configuration is forgotten only once its own acceptors hold the prefix.** The paper
  has three scenarios that allow the GC of a configuration (MMP §3.5). In scenario 3 the
  chosen prefix is stored on `f + 1` machines that are not acceptors, and the leader informs a
  Phase-2 quorum of `C_b` that it is chosen. v1 does not use it, with a replica tier too: the
  leader opens the GC once a Phase-2 quorum of `C_b` holds the prefix up to the election fence
  (`node/gc.rs`, `specs/tla/truncation-reconfig/`). This rule asks more than the paper, so it
  is safe where the paper is. The cost: the quorum of the new acceptors must hold the prefix,
  where the paper only informs it. No step plans scenario 3; it is a change of design that
  needs Pierre's go.
- **L30. The pair rule does not avoid a pair it knows is dead.** The paper draws the proxy and
  the column of each `Phase2a` at random (SRSM §3.2), and frankenpaxos moves a round-robin
  counter; neither avoids a dead proxy or a dead column. paros derives the pair from the slot
  and the round (`AcceptorConfig::column_of`, #1787 (C1 grid and pair rule), Pierre's choice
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
- **L25. A node takes each client call once only while it remembers it** (#1731 (a repeated
  Truncate trims an acknowledged block)). The network may repeat a packet, so a node takes only
  the first copy of a call (by sender and call id) and drops the others. It remembers a call for
  `pending_ticks`, as long as it keeps a call that waits, and a restart forgets it. A copy that
  comes after that time changes no record: a `Write` names its position (paros-journal is
  single-writer), a `SetLeader` is a compare-and-set, and a `Truncate` never trims past the end
  its caller saw. But the copy can apply after the node answered the first one with a
  refusal such as "not the leader", so the caller can see a refusal of a call that took effect.
  The network of paros-journal-moonpool sends the two copies of a repeated packet one after the
  other, as two frames, so a cut that falls between them and lasts longer than `pending_ticks`
  brings the copy late. A sender that restarts at the same address draws the first id of its
  calls at random (the journal controller since #1729 (controller across restarts), the handle
  since the fresh review C5 of the stage 1 close-out): with ids that count from zero again, the
  node would drop the new call as a copy of the old one, and the answer to the old call would
  reach the new call. A handle also takes a write answer only at the position it asked for. The refused-then-applied case is red in the chain judge
  of journal-sim (a refused truncate allows no `first_seq`); no seed has reached it, since a
  copy must come after `pending_ticks`. A call that takes effect at most once, whatever the
  delay (a table of the applied calls in the replicated state), is a change of the core: it
  needs Pierre's go.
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
  user that needs it: stage 2 lifts the first one for the election library, and parosd is the
  user of the others.
  - **One writer.** A journal of `paros-journal` is single-writer: a `Write` and a `Truncate`
    carry the leader uuid, and a call with the unset uuid gets `WrongMode`. The core has
    `WriterMode::Multi`, but no walk of consensus-sim runs its fold, and the TLA+ model of its
    rules is not in the tree (the batcher models and walks cover the batches of a journal of
    many writers, not the switch of modes). Stage 2 verifies it in the core first, then adds
    many writers to the journal.
  - **A majority only.** Each configuration of nodes and each matchmaker set uses majority
    quorums (`QuorumSystem::Majority`). The core builds grids, but the journal and its
    controller do not use them. So the holds of rules 11 and 13 of `paros-controller` (a
    spare outside a pool, and a new configuration that loses a column) never fire in this
    journal: it has one pool for every node, and only majorities.
  - **A lost matchmaker store is not healed under its id.** A wiped node never runs again
    under its id, and the controller moves the journal onto a spare. A matchmaker store with
    no identity mark refuses every bootstrap, so it never serves again under its id, and item
    M2 of `paros-controller` replaces it. journal-sim never wipes the disk of a matchmaker
    process, and no matchmaker store takes a storage fault: what a matchmaker does when its
    store fails is decided in #1770 (matchmaker faults in journal-sim).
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
  lost majority. Six gaps stay:
  - Only the node that registered a configuration ends its shard, from what it remembers. A
    node that restarts forgets its registrations, so their shards stay declared until it
    registers the same configuration again, and a node that retired or lost its disk never
    ends them. The simulation then keeps a majority of each one, also once a floor passed it:
    this protects more than the journal needs, never less, and the engine admits fewer faults
    on those hosts for the rest of the run.
  - The floor can end the shard too early. Each matchmaker keeps the highest reconfiguration
    it took as the effective configuration (`MatchmakerHardState::effective`), and no garbage
    collection takes it. A campaign that hears it above the floor adopts the target and needs
    a majority of it, after the shard ended. This gap closes when the effective configuration
    leaves the core (#1779 (remove the probe and the effective configuration)); the floor is
    then the rule of the paper (MMP §3.4).
  - A registration shard has no records, so a call that adds a host counts it as a copy. A
    host that a wipe hit before that call counts as a whole copy. A host whose wipe is
    decided but not landed at the call counts as lost, and stays lost: no later call adds it.
  - A booking (one shard for each fence and target of a caller) ends at the answer that the
    move started (its leader declared it before the answer left), or once a later fence
    passes it: the next call of the handle, or a leader bound to a later configuration in the
    controller's view. A refusal leaves it declared: it tells the state of one node, and a copy
    of the call that the network repeated (L25) or that an earlier hop left at another node
    can still start the move. A booking of a handle that never calls again, or of a controller
    that restarted (it keeps its bookings in memory), stays declared for the rest of the run:
    the engine keeps a majority of its hosts, which are spares or members. A deposed leader
    still bound to the old fence can take a late copy of the call after the booking ended; it
    declares the move before it registers the target, but a host wiped between the end of the
    booking and that copy has no shard.
  - The last call of a shard wins. A deposed leader that does not know it yet declares its view
    again every `RENEW_BEATS` beats, until CheckQuorum makes it step down (within two windows of
    its clock). In that time its view replaces the view of the true leader.
  - A leader declares at most `OLDER` older prior configurations, each in a shard of its own. A
    leader with more prior configurations leaves the oldest undeclared, and the declared check
    of journal-sim turns the seed red: no seed found one.

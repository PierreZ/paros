# Known limits

What the code on `main` does not do, as a numbered list. An entry says what the code does,
and what would decide the point later. A design text that leaves a point open names its entry
here. Numbers are never used again: L1, L3 to L14, L16, L18, L22, L23, L24 and L28 are gone.

## The consensus core

- **L2. A part of the consensus has no model that follows the core.** A Quint model takes each step
  of the walks of the single decree, of the batcher, and of the cell with no faulty record
  (`docs/walk-traces.md`). It judges the core with the driver of the walk. The decree of a
  matchmaker handover has its own driver, and the model there sees its votes and not its promises. No
  model has the reads, the proxy leaders, the results of the replicas or the disk faults
  (#2193 (a model for the cell walk)).
- **L17. The size rules of a matchmaker set are rules of the caller, with no check.** "Only a
  resize record changes the size" and "a resize waits for the handover" (`consensus-overview.md`) need a control journal that records the size. The core proposes the
  target that the caller names and does not check a size. The TLA+ check of the resize rule
  (`resize_during` of [`specs/tla/handover/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/handover/), at commit `6f74c3e` of main) left the tree with
  the register and the size of that model (#1669 (models judge the code)). It comes back with
  the caller that records the size.
- **L32. The leader avoids only the failures that it hears** (#2027 (a dead grid column
  makes the leader campaign without end)). The leader skips a late column (D19) and a
  proxy leader that is behind (D14), both by the answers to its own beats. It does not see a member
  or a proxy leader that answers it and does not reach the other one. Each slot on such a pair heals
  only by a new round: a learner's `Recover`, or the leader's own clock, one election timeout later
  (`node/recover.rs`). Every slot ends ([`specs/tla/grid-recover/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/grid-recover/)),
  but the leader campaigns again for as long as the clients write, and refuses writes during each
  campaign. Each campaign also starts the GC tally again (`node/gc.rs`), so a floor becomes
  effective, and a node retires, later. The pairs walk one step per round only while one leader
  campaigns again; a round that jumps (a refusal raises the round floor) can land on the same pair
  again. When a proxy leader that reaches no acceptor answers before all the others, or when
  the best column has a member that no proxy leader reaches and each other column is late, every slot goes
  there in the rounds that skip, and nothing is chosen in them; in the rounds between them the
  pair rule gives it one slot in `p`, or the column one in `cols`, and the journal advances. Each such round lasts one election
  timeout. Before the skip starts, a new leader gives slots to the lost column for two beats, so a
  lost member costs the first leader that meets it up to three new rounds: the next
  round that skips is at most three later (D19). That counts rounds, not campaigns: another candidate
  that raises the round between two campaigns of one leader can keep that leader on rounds of one
  kind, until a random election timeout changes the order. A leader whose own round trip is
  longer than its election timeout campaigns again and again, whatever the column: the timeout of a
  deployment must be above it.

- **L35. A replica tier, once deployed, keeps its size** (#1976 (a learner that leaves the
  replica tier)). The core has no rule for a learner that leaves the tier: a node takes catch-up
  only from a learner of the configuration in force. So a leader and an owner's order refuse a move that changes the
  `replica_count` of the configuration that the node believes in force when it is above zero
  (`ReconfigureRefusal::TierChange`). A first tier on a configuration with none is allowed, so
  that a running journal can add a tier. The refusal does not cover a campaign: a node that
  missed the move to a first tier, by a crash or a partition, still campaigns with its older
  configuration (as `node/matchmaking.rs` allows), and if it wins, the tier is dropped. No
  program of the tree changes a tier today (`paros-journal` builds none, controller rule 12 and
  every `consensus-sim` flavor keep the counts). What
  would decide the point: a retirement rule for a replica that the configuration in force does not
  count (it stops only once the floor point over the learners in force reaches its acceptor
  floor). The reports are no part of it: a report counts only for the leadership whose beat it
  answers (D7 of `docs/design/paper-departures.md`), and a move is a new ballot.

## The journal controller

- **L15. No walk makes the thresholds of the controller matter** (`journal-controller.md`). The walk of the
  controller reads every party at each tick, so `max_age` and `silent_windows` heal every seed
  whatever their values; v1 uses `max_age: 4` and `silent_windows: 2`, and the caller chooses
  its `Policy`. A walk where feedback arrives late in the quiet phase is not built. #1421 (the
  cell runs the controller of each journal) decides it.

## The journal library

- **L21. The retired set of a registry travels whole** (#1708 (packet above the frame
  limit), #1873 (page the handover registry)). Every packet has a byte bound: write limits, a
  `TooLarge` refusal, pages of one write, registry pages of `Limits::registry_page`
  registrations for a campaign and for a handover, and a leader feedback with at most
  `Limits::registry_page` earlier configurations. One list is not paged: the retired nodes of
  a registry, in each page of a handover and in `MatchmakerFeedback::retired`. It holds one id
  for each node that ever retired, and a machine that comes back under a new id adds one.
  The core never forgets one. `frame_bytes` keeps room for `RETIRED_PER_POOL` ids (2, a chosen
  count) for each node and matchmaker of the pool. Past that count such a packet is not sure to
  fit; a packet that does not fit meets `PacketTooLarge`, and journal-sim fails the seed.
  Also, a journal that restarts with lower write limits can hold a write above them; nothing
  checks it.
- **L25. A node takes each operator call once only while it remembers it** (#1731 (a repeated
  Truncate trims an acknowledged block)). The network delivers a packet at most once and a
  handle never reuses a call id; as defence in depth, a node takes only the first copy of an
  operator call (by sender and call id) and drops the others. The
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
  before the set in force too, except one whose machine the harness keeps off.
- **L27. Bounds of the moonpool adapter and of a node's memory** (fresh review C5 of the stage 1
  close-out, 2026-12-12). These bounds are known and not checked at the call:
  - A node remembers each client call that it took for `pending_ticks` (L25), and holds each
    read that waits and each reader it knows. Each of the three counts is bounded by
    `Tunables::held_calls` (4,096 by default): past it the node answers `ClientAnswer::Busy`, and
    the handle calls again later or at another node.
  - The mailbox of a task in paros-journal-moonpool holds at most `MAILBOX_PACKETS` packets and
    `MAILBOX_FRAMES` frames of bytes (an empty mailbox always takes one packet). A packet beyond
    either bound is dropped, as a lost packet is.
  - A moonpool-journal batch holds at most 65,535 writes. A matchmaker installs a registry
    in one batch, so a registry above about 65,000 registrations is refused at every load, and
    the matchmaker stops. Since #1873 a handover carries the registry in pages, so this batch is
    the first bound that a very long run with no leader meets. An install in several batches
    belongs to the store of `paros-journal-moonpool`, not to the protocol.
  - The metainfo of a node store (its configuration and its scalars) must fit one metainfo
    block of moonpool-journal (about 4 KB). A pool of about a hundred nodes with large ids does
    not fit, and the node does not format.
  - `rpc_config` gives the frame of one journal. Every runtime that carries a task of the
    journal must use it: a runtime with a smaller frame drops a large packet with no error at
    the sender. The journals of a cell share the runtime of each machine, and a runtime fixes its
    frame when it starts, so a cell fixes the write limits once, for all its journals:
    `JournalRpc::network` refuses a journal above the frame. They share the queues of the
    runtime too.
  - The memory of the retained log still grows with each write, but not by its bytes (#2208
    (memory grows with each write)). A node and a replica each keep their newest records in
    memory, up to `WINDOW_BYTES` (8 MiB, `JournalConfig::limits`), and read an older one from
    the disk. A restart keeps the same ones. What stays for each older write until a
    truncation is its place in the core, the position and the slot: about 0.12 kB for each write
    on a machine with a node and a replica. The index of moonpool-journal keeps one entry for a
    run of slots, not one for each slot. The row of each client is apart from this (L31).
    Two cases keep more in memory. A record stays until it is folded, reported durable and
    below the acceptor floor. And a load that finds no sealed state that it can read keeps every record,
    until the node has a base again. After a restart the fold reads the older records from the
    disk one time more, one by one.
- **L29. The scope of the journal library, stage 1** (the plan of the stage 1 close-out, agreed
  by Pierre on 2026-12-12). These limits are choices, not faults. Each one is lifted only for a
  user that needs it: parosd is their user. (Many writers, the first one, was lifted by #1837
  (many writers in paros-journal and journal-sim).)
  - **Grids: one silent member at a time, no 3 by 3.** A journal may choose an acceptor grid
    for its configurations (`JournalConfig::quorum`), and every configuration is built with
    it (`JournalConfig::configuration`; `scripts/check-journal-quorum.sh` fails on a quorum
    system that the code of the journal names outside `config.rs`, other than as a pattern).
    journal-sim runs 2 by 2, 2 by 3 and 3 by 2 grids, which tolerate one failure; no seed has
    the processes of a 3 by 3 grid. The controller replaces one silent member at a time, so
    with two silent members of a grid it holds (rule 13) until one answers again; the rule
    12 that replaces several is #1868 (roles in the journal), step 2. The hold of rule 11 (a
    spare outside a pool) never fires: every node has the one pool of the journal. Each
    matchmaker set uses majority quorums.
  - **Replicas: a fixed tier.** A journal may run a replica tier (`JournalConfig::replicas`,
    `run_replica`, D15 of `paper-departures.md`), and journal-sim runs one on some seeds. No
    replica is ever added or replaced: a lost one starts again empty under its index. No
    handle reads from a replica yet. A cell of parosd books three for each journal (#1987).
  - **A lost matchmaker store is not healed under its id.** A wiped node never runs again
    under its id, and the controller moves the journal onto a spare. A matchmaker store with
    no identity mark refuses every bootstrap, so it never serves again under its id, and item
    M2 of `paros-controller` replaces it with a spare. The machine of a lost node joins
    again as a new node under a new id: each configuration carries the address of each member,
    and a new node announces itself to the controllers and, while it knows no leader or is a
    spare, to the nodes it knows, which admit it to their pool and pass it on to the leader; with
    no leader it also asks the matchmakers and the controllers where the members are (M16)
    (#1869 (pool refills)). The pool that an
    announcement grows lives in memory: a node that restarts forgets a new node that no
    configuration it stores names, until the new node, which then hears no leader, announces
    itself again. A spare announces itself to each node it knows at each announce period for as long as it
    is a spare: a little traffic for each spare. journal-sim runs such a node on the machine of
    each lost node, and parosd too; in journal-sim the record
    rot and the aimed rot strike only the first node of each machine. The machine of a lost
    matchmaker runs a new matchmaker under a new id the same way; a node admits a joined matchmaker to its pool when a set
    that names it reaches it. journal-sim wipes and damages matchmakers (#1770
    (matchmaker faults in journal-sim)); its fault engine never takes more matchmakers than
    the spares can replace (the matchmaker pool shard of `paros_journal::shard`).
    moonpool counts the copies of a shard by machine, and the new node or matchmaker runs on the
    machine of the lost one. So each loss declares every shard that names the lost one again,
    without it and with as many copies to keep (`Listed` of `paros_journal::shard`), before the
    new one runs.
  - **A task finds the members only through a task that it knows.** A handle, a batcher or a node
    starts from a `JournalConfig`, whose list of controllers is fixed, and asks the nodes, the
    matchmakers and the controllers that it knows (M16 of `paper-departures.md`). When all of them
    were replaced since that configuration, it finds nobody, and each call of a handle ends as
    unknown. In a cell, the configuration comes from the description of the journal, which names
    the tasks of today. A call of `paros_client::Journal` that gets no answer opens the journal
    again with the description of today, except while an append has no answer. A handle that a
    program keeps by itself, and a task that already runs, get no newer description
    (#2286 (replace dead roles)). Only the place of a batcher, an unbatcher or a proxy leader
    changes for them, when the program calls `JournalConfig::move_helper` (D21).
  - **One journal for each set of tasks.** A `JournalConfig` names one `JournalId`, and each
    task (a node, a matchmaker, a controller) serves that journal alone. A runtime of
    paros-journal-moonpool can carry the tasks of many journals, each at its own address. A
    service that holds many journals on one machine (parosd) adds its own key above this.
  - **Formats of version 0.** The packets carry the types of `paros-consensus` in `postcard`
    over their `serde` derives, inside one protobuf envelope, and the stores of
    paros-journal-moonpool keep the layout of today. Nothing reads an older format: a change
    of a type of the core changes the bytes on the wire and on the disk. The formats freeze
    with parosd.
  - **Judged in the simulation only.** journal-sim judges paros-journal-moonpool only under
    moonpool-sim; the example of paros-journal runs in one process on its own executor. The
    example `journal_tokio` of paros-journal-moonpool runs the same program once on the tokio
    providers (real sockets on one host, a temporary directory), with no fault: it shows that
    the adapter needs nothing of the simulation, and judges nothing more. moonpool comes from
    one git commit until it publishes, so neither crate publishes, and stage 1 ends with no release (Pierre, 2026-12-12). The endpoints of
    the network are public: there is no tenant and no token.
- **L30. What the journal declares to the simulation** (#1764 (adopt the fault engine); Pierre
  chose on 2026-12-14 that the leader alone declares the nodes). The fault engine of moonpool
  protects only what the journal declares with `shard!` (`paros_journal::shard`). Each node
  declares each configuration that it registers at the matchmakers (a campaign, a move) in a
  shard of its own, which ends once a garbage-collection floor above the highest ballot that
  registered it is effective: a registration can reach only some matchmakers, and a later
  leader whose campaign met none of them never declares it, while every later campaign that
  meets one of them needs a majority of it (#1803 (keep a started move protected)). A stale
  campaign (a node outside the configuration in force, with an old stored configuration) can
  register an old configuration above the floor of the leader, so a configuration that the
  leader dropped can be needed again. The caller that books a move (an operator's handle, a
  journal controller) declares the target before the call leaves, because the leader declares
  the move only once the call reaches it, and a target wiped in between is registered with a
  lost majority. A journal controller chooses the target from feedback that can be older than
  a wipe, so it sends the call only once all but the failures that the target tolerates
  answered an ask sent after the booking, a Phase-1 quorum among them. The shards of the registrations and of the bookings belong to the run, not
  to the task that declared them (the `Ledger` of `paros_journal::shard`): a floor that any node
  knows ends every registration below it, so a node that restarted, retired or lost its disk
  leaves its registrations only until the next floor, and a caller ends the bookings of its
  earlier runs at the same address. journal-sim checks the views: a journal settles only once
  the view of its leader names no next or older configuration. Six gaps stay:
  - The shard of a registration ends once a floor above its ballot is effective, or once every
    matchmaker of the latest set reported a floor above its bound and none keeps its
    configuration; a node then opens no new one. An order and the campaigns of one configuration
    end apart, and the shard ends with the last of them. A registration that the ledger knows
    only from the report of a matchmaker also ends once every member of a later set reported and
    none keeps it. A campaign with an answer of the old set from before it stopped can have
    heard one, or can still hear one there: it can lose its Phase 1, and the next one asks the
    new set. An order, or a stale campaign (a node outside the configuration in force) while one
    matchmaker has not taken the floor, keeps its shard until then: that matchmaker would
    register a late copy of the request (#1853 (stale registration and booking shards)). A boot
    of a node ends its orders that a crash lost before their persist. An order of a node that
    never boots on its store again, and that no member of the matchmaker set in force keeps, has
    no rule that ends it (#2011 (order of a lost node)). The node pool then also keeps as many
    copies as the configuration of that order has members.
  - A registration and a booking have no records. Each node
    store claims them (`paros_journal::shard::node_families`), so a host whose node store a
    wipe erased counts as no copy, also when a later call names it, and a damage of the store's
    bytes that hold no record costs each copy, since the store then refuses its whole disk
    (#1839 (damage in a node store does not cost its registration shards)). A host counts once
    any node store of the journal on it holds the claim, also a store of another node. So no
    shard names a node or a matchmaker whose store is lost, also a shard that stood before the
    loss (`paros_journal::shard::lose_node`, `lose_matchmaker`): its machine can run a new one
    by then, whose store is no copy of the lost one (#1917 (old configuration registered
    again), #2145 (the new node of a replaced machine)). A host
    whose wipe is decided but not landed at the call counts as lost, and stays lost.
  - A caller books only a call fenced by the latest configuration that it read in force, and
    sends no call fenced below it: every leader that knows a later fence refuses such a call.
    A booking (one shard for each fence and target of a caller) ends at the answer that the
    move started (its leader declared it before the answer left), or once a later fence
    passes it: the next `members()` read of the handle that finds a later configuration in
    force, or a leader bound to a later configuration in the controller's view, also for a
    booking of an earlier run at the same address. A refusal
    leaves it declared until then: it tells the state of one node, and a copy of the
    call (L25) or one that an earlier hop left at another node can still
    start the move. A `Replication` or `Unchanged` refusal is the exception, and it ends the
    booking: every node that passes the `Stale` fence gives the same answer. A caller books no
    target that no node starts a move onto: one with no member, fewer than three nodes, or the
    configuration bound to the fence. A booking of a handle that never calls again, or of a
    caller that ends with no answer (`Unknown`, or a dropped call) at the fence in force,
    stays declared until a later fence, which a steady journal never brings: the engine keeps
    a majority of its hosts: no fact of the run tells when no copy of the call can start the
    move any more (#1853). The node of the fence ends every booking fenced at a
    ballot of its own once it promised a ballot above the fence, its own or that of another
    node (`Bookings::end_passed_by_owner`): only that node at that ballot starts the move. A
    booking whose fence node is lost before it promised such a ballot stays. A deposed leader
    still bound to the old fence can take a late copy of the call after the booking ended, or
    the first copy of a handle's call fenced below the latest fence that it read (no booking); it
    declares the target in the shard of its registration before it registers it, but a host
    wiped between the end of the booking (or the read) and that copy has no shard.
  - The last call of a shard wins, so each call of the nodes shard carries the leader's ballot
    as its `epoch` (`declare_nodes` in `paros_journal::shard`), and the simulation drops a call
    below the highest epoch: a deposed leader that does not know it yet declares nothing there.
    The epoch takes only a ballot that won its Phase 1, never the fresh round of a campaign. The
    node pool follows the leaders by the same rule in the `Ledger`, which lives for one run
    (`moonpool_buggify::run`).
  - A campaign that reconfigures declares its move in the nodes shard. When the campaign never
    wins, that call (every configuration in force at its leader, and last the target) stands
    until the next leader declares its view.
- **L31. The client table never forgets a client** (#1792 (batchers, unbatchers and replies in
  paros-journal)). Writes, set leaders and truncates are requests of the client table
  (Compartmentalized Paxos §3.3): the journal state keeps the last request and its outcome for
  each `ClientId` that ever sent one, as the frankenpaxos replica does, and no rule removes an
  entry. A handle speaks as one pseudonym for each request it has in flight at one time and uses
  its pseudonyms again, but each new handle (a restart of its process) draws new ones. So the
  table grows with the handles that ever ran. It lives in the sealed state of each node store,
  which each truncation writes whole, and a `TrimmedTo` carries it in pages of at most
  `Limits::table_page` rows (#1874 (bound the client table)), so no frame bounds the whole table.
  One request brings up to `Limits::table_answer` (32) small pages, `TABLE_PAGE` rows in all.
  The learner holds the pages it gathered in memory until it jumps, and a gather ends only if
  the peer's floor stays at one point for its round trips: a journal that truncates more often
  than that keeps a node below the floor of a table larger than one page (4,096 rows by
  default). When no peer serves the point any more, the node starts again at the lower point of
  the live peers, after `Limits::table_patience` of their answers. The
  entry has no local twin: a node that loses it to rot needs a peer, and a journal of one node
  does not heal it. Forgetting a client is a rule that the papers do not give (a late copy of a
  forgotten client's request would run again), so it needs a
  simulation judge with a red control first.
- **L33. A ticket lives in the memory of its handle** (#1872 (resume a request after
  `Unknown`)). While a journal has no leader, the log does not
  deduplicate a write: only the client table runs a request once. A caller that waits on its `Ticket`
  again after `CallError::Unknown` sends the same request, and the write runs once. A caller
  that restarts (a new handle) loses its tickets: its next try is a new request, and it writes
  the records two times when the first call lands. It must accept that, or read the journal to
  find its records first.
- **L34. A long outage delays the next election** (the election wait of paros-journal). A node
  doubles the range of its election timeout for each campaign that brought no leader
  (`Tunables::election_doublings`, five by default), so that the nodes that a long campaign does
  not ask leave it the time to end. Each campaign that matchmakers or acceptors refuse, or that
  gets no quorum of acceptors, so makes the next wait longer. After such an outage the next
  campaign can come up to 32 s after the quorum is back, and up to 64 s when only nodes outside
  the configuration that they store can campaign: such a node waits two timeouts. A lost
  `Prepare` or two campaigns at once can cost one more timeout. A campaign that takes longer than
  the longest range can still be restarted by the campaigns of other members (a `Prepare` of a
  node outside the configuration does not restart a member's clock). The first range comes back once a
  leader lasts.
- **L36. The failure contract is not kept in six places** (`failure-contract.md`, decided by
  Pierre on 2026-12-23). The contract says what a journal owes when a role stops answering. The
  code differs:
  - A replica tier is fixed for the life of the journal (D15 of `paper-departures.md`): the core
    has no rule for a learner that leaves the tier (L35). A replica that lost its disk starts
    again empty under its index.
  - The cell gives the seats with a store of a lost machine only to a new machine at the same
    address (`cell.md`, decision 4). A machine that is gone for good leaves its replicas and its
    spares with no replacement. The other tasks go to another machine (`cell.md`, "The tasks of a
    silent machine").
  - A running task or handle does not learn the address of a journal controller that moved to
    another machine. It asks the controllers only when it hears no node, and it still has every
    matchmaker that it knows. So it can stay without members until its machine starts it again,
    but only when each controller and each matchmaker of its start is gone.
  - A machine that answers, and that no longer reads the control journal, can get the place of a
    helper. It never starts it, and the cell controller finds the machine well, so nothing moves the
    helper again. The other two do its work.
  - The journal controller finds a replica silent after `Tunables::replica_silence`, and nothing
    acts on it.
  - Only five rules have a simulation judge tied to their row. In journal-sim: the new place of a
    helper (the judge `places`, with the control `Break::KeepsOldList`, D21). In parosd-sim: the
    booking of a new helper and of a new journal controller (the judge "whole again", with the
    control `Break::NeverReplaces`). In consensus-sim: the skip of a
    proxy leader (the walk `lost-proxy`, D14), the skip of a column by a leader (the walk
    `lost-member`, with the controls `AnswersForTheLost`, `PairColumn`,
    `SkipsEveryRound` and `DeafToTheReturnedMember`, and the walk `lost-member-direct`, with the
    control `PairRuleInTurns`, D19) and the skip of a row by a reader (the walk
    `silent-grid-reads`, with the controls `AnswersNoRound`,
    `ForgetsAtLeadership` and `DeafToTheReturned`, D5).

  What would decide each point: its rule, with a simulation judge and a red control. The
  steps that are left are in #2286 (replace dead roles): the replicas, then the spares.
- **L37. A leader is silent until it beats at a new ballot** (#2144 (a slow disk ends the leader)).
  A leader repeats its beat while it waits for its disk, but only a beat that it sent before. A
  node that just won has none until its first batch is durable. On a slow disk that write can
  outlast the election timeout, and another node campaigns. Seen with a store that rolls to new files on a disk of about
  120 operations each second.
- **L38. A disk that answers each call late keeps its leader** (#2144 (a slow disk ends the leader)).
  A leader repeats its beat for 3 s of one storage call (`Tunables::repeated_beats`), and each
  call starts the count again. So a leader whose disk hangs falls after 3.5 to 4 s, not 0.5 to
  1 s, and one whose disk answers each call after just less than 3 s stays, while calls of the clients time
  out and two healthy nodes wait. A follower behind such a leader also asks the whole pool later,
  since it counts the beats and not their copies. A follower repeats its answer to a beat in the same
  way (#2189), 3 s at most for one answer. So the controller replaces a member whose disk hangs up to 3 s
  later, and a leader whose followers all hang steps down up to 3 s later. Each new answer starts the
  count again, so a member whose disk answers each call after just less than 3 s also stays. What would decide it: a rule that compares the disks of the
  members, with a simulation judge and a red control.
- **L39. Slow reads can cost the cell its controller** (#2149 (a cell with no controller on slow
  disks)). The controller stays alive with messages between the memories of the machines, so a slow
  write takes no turn from it. But it leads only while a read of the journal of the election shows its
  turn, one time in each lease (14 s). The lease covers one lost answer when each other call takes up
  to three quarters of the call timeout (3 s). Two lost answers in a row, or slower reads, can end the
  term of a live leader, and another machine then takes the turn. The call timeout counts only silence
  (D22 of `paper-departures.md`), so a read behind large data on a slow link can also outlast the lease.
- **L40. The last megabytes of a sender count as passed** (#2331 (large writes on a slow link)). A
  wait stands still while data moves (D22 of `paper-departures.md`). The kernel takes bytes into the
  buffer of the socket before the link carries them, and the sender counts them as passed. So a
  sender on a slow link can count silence while its last megabytes are still on their way, and send
  once more. The receiver sees them come, so its own waits stand. The simulation does not model
  this buffer beyond `tcp_send_window_bytes`. What would decide it: a run on real sockets with a
  slow link, or a read of the bytes that the kernel still holds.
- **L41. Large writes on a slow disk can leave the journal with no leader** (#2333 (large writes on a
  slow disk)). D22 looks at the links only. A write of 9 MiB on a disk of 6 MB/s takes longer than
  the election timeout, and no data moves on a link in that time.
- **L42. A lost message on a slow link that never rests heals late** (#2331 (large writes on a slow
  link)). While other data moves on the link, the clocks go on only as the link carries its shares, and a
  whole wait takes all that can wait on the link: two frames in each direction, 40 MB or more with writes
  of 10 MB. At 640 KB/s that is a minute, where a silent link heals in 1 s. All journals between two machines share the
  link. What would decide it: a sign from the network that one message was lost.

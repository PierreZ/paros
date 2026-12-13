[← 11-alternatives.md](11-alternatives.md) · [Index](README.md)

## 12. Known limits of v1

Version 1 is one stable version of `paros-consensus` (Pierre, 2026-12-02: Matchmaker Paxos and
Compartmentalized Paxos, plan <https://claude.ai/artifact/TcGjbWc1kWU5VFRzftjTB7>). This chapter
lists what v1 does not do. Each entry was a point marked **Open** in another chapter; that
chapter now names the entry here. An entry says what v1 does, and what decides the point later.
An entry does not change a recorded decision. L19 and L20 were not points
marked **Open**: they are two rules of the Matchmaker Paxos paper that v1 leaves out, and
the knowledge cards of matchmaking, reconfiguration and configuration GC name them.

Entries L1, L2, L16, L17, L19 and L20 are about the consensus core, L15 about the journal controller, and L21 and L24 to L29 about the journal library (§12.6). L22 and L23 were closed and their numbers are not used again. Entries
L3 to L14 and L18 are about the service above
the core (parosd, the coordinators, the coordination store, the simulation of the whole
service). v1 builds none of that service: it is at the git tags `v0.2.0-alpha.1` and
`journal-design-a`, and the parosd plan (#1409 (build the layered parosd)) decides each point
when its part is built again.

### 12.1 The consensus core

- **L1. The matchmaker is the registration matchmaker of the paper.** v1 does not turn the
  matchmaker into the register of rule 1 (a campaign that reads the configuration in force and
  registers nothing), and steps 2.3 to 2.5 of §7 are not done. Rule 1 is not planned for v1
  (§4, "Rule 1: seal the latest configuration"). The registration matchmaker stays for the users
  of the library (Pierre, 2026-11-20, #1315 (bring docs and models in step with the v1 scope));
  the register of the journal is an optional role beside it (§2.16). Step 2.3 of §7 decides how
  steps 2.3 to 2.5 change; it is restated before it starts.
- **L2. TLC traces are not replayed on the core as a conformance run.** v1 checks the other
  way: each walk of `consensus-sim` is checked against its TLA+ model with TLC
  (`tests/traces.rs`), and each trace that TLC finds in a model becomes a red unit test before
  the fix (§6, the proof rule). A replay of every trace that a model accepts on
  `paros-consensus` is not built; step 1.6 of §7 decides whether it is.
- **L16. A matchmaker handover whose target lost a member waits for a new target.** The
  `Stop` carries the target that the caller named, and a finish proposes that target again
  (§4.1, rule 2; #1668 (named target in Stop, close at f+1)). The bootstrap needs every member
  of the target, so when a member of the target is gone for good, the handover ends only when
  a caller names a new target (`specs/tla/handover/`, `live_noretarget`). This is the rule of
  the paper (MMP §5: the proposer chooses `M_new`). No component of the tree names a new
  target today. Rule 3b of `paros-controller` (#1736) can make this case: the spare that it
  names can stop for good before it holds the bootstrap, and rule 3a then orders a finish
  toward the same target. Rule 3a now names the new target (§4.8): each silent member is
  replaced by a spare, or, with too few spares, dropped while a majority of the target stays.
  A handover whose target lost a majority still waits.
- **L17. The size rules of a matchmaker set are rules of the caller, with no check.** "Only a
  resize record changes the size" and "a resize waits for the handover" (§4.1, rule 2; #1230
  (rules no check tests)) need a control journal that records the size. The core proposes the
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

### 12.2 The simulation of the whole service

- **L3. No simulation of the whole service.** The simulation of the cell (`paros-sim`) was
  removed on 2026-11-19 (`docs/archive/v0.2.0-alpha.1/README.md`). So these points of §6 wait
  for it (#1445 (the whole journal under moonpool-sim)): the bound of the heal check (today
  `recovery_budget_ms` plus the longest `machine_replace_after`; phase 4 gives one fixed bound),
  the target sizes of control journals and sets, a double storage fault in the fault policy, the
  share of seeds that a gate of step 1.4 asks, the oracle mutants of #973 that #1177 tracks, and
  the step that turns the simulation of the service on in CI again. In v1, `consensus-sim`
  judges the core: walks with faults on, the trace checks and the coverage gate.

### 12.3 The service above the core

- **L4. Whether the coordinators move onto the coordination store** (§3.3, rule 3) is decided
  after the store is built.
- **L5. A leader moves only by an election.** The cooperative handoff left the core on
  2026-12-02 (`docs/archive/handoff/`). So the balance of leaders (§3.3) and the WPaxos
  majority-zone policy (§3.4, #581) have no way to move a leader other than an election. Decided with the balance of
  leaders.
- **L6. The offline mint does not learn the `u64` of a tenant** (§3.5, §3.8). Decided by #1431
  (the frontend role, the resolver and the Biscuit adapter).
- **L7. The cell's own control journal** and its durability (`cell configure`, F16 of §4.6) are
  decided by #1421 (the placement port) and #1423 (the control crate and its cell module).
- **L8. The names of the crates to come, and the layer table.** The names in §4.4 and §4.5
  (`paros-election` for the store, its record header key and its model folder) are placeholders
  until each crate is created. CI holds the layer table of the crates that exist
  (`scripts/layers.sh`); the numbers of the crates to come are a proposal until Pierre agrees
  (open point 1 of #1409).
- **L9. Where a tenant coordinator runs on a small cell** (hosted by the cell term or not, C6 of
  §4.5) is decided by #1423 and #1430 (the tenant catalog in the cell).
- **L10. Where the leader candidates of a journal run** (§4.5): the answer of §4.5 puts them with
  the stateless roles; #1421 confirms it.
- **L11. The protobuf types** of the moonpool adapter are written by hand or generated from the
  Rust types (§4.4). Decided by #1330 (the moonpool adapter).
- **L12. The fields of the info table** of each control level (§4.4). The tenant and cell tables
  are built before the universe table. No step decides the fields yet.
- **L13. The birth nonce of `Assign`** (§3.8, §4.4). The first build has none; the form of the
  key, and whether a control journal that recovery rebuilds needs a nonce or tombstones rebuilt
  from the hosts, are decided by #1419 (the tenancy wrapper and paros-names) and with recovery
  (§3.10).
- **L14. The open points of the coordination store** (§4.4): how to drop old tombstones, a
  checkpoint that tolerates records between the read and the checkpoint, who sends expiries and
  checkpoints, the heartbeat and timeout values, the size limit of a checkpoint, and whether
  `TTL` and `CONTAINER` nodes are in the first version. Decided when the store is built again on
  the new journal (#1420 (paros-election)).

### 12.4 The journal controller

- **L15. No walk makes the thresholds of the controller matter** (§4.8). The walk of the
  controller reads every party at each tick, so `max_age` and `silent_windows` heal every seed
  whatever their values; v1 uses `max_age: 4` and `silent_windows: 2`, and the caller chooses
  its `Policy`. A walk where feedback arrives late in the quiet phase is not built. #1421 (the
  cell runs the controller of each journal) decides it.

### 12.5 The grid in the service

- **L18. How a person asks for a grid** (§3.4). The acceptor partitions and their `partitions`
  word left on 2026-12-07 (#1662 (keep only the full-column grid)). The core builds the
  full-column grid of SRSM §3.2; the `configure` word that sizes its rows and columns from the
  survive number is decided when the service is built again above the core.

### 12.6 The journal library

- **L21. Two packets of the journal have no byte limit** (#1708 (packet above the frame
  limit)). The data path is bounded since 2026-12-12: write limits, a `TooLarge` refusal, pages
  of one write and a frame sized from them (§2.7). Two packets still carry data that only the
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
  its caller saw (§2.6, decided by Pierre on 2026-12-12). But the copy can apply after the node answered the first one with a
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
  judge of journal-sim, C1 of the stage 1 close-out, 2026-12-12). A handover publishes the
  chosen set to a quorum of the old set and a quorum of the new one (quorum everywhere), so a
  member of the old set that is not in the new one can stay frozen with no known successor.
  It serves nothing: a node that meets it learns the set in force from the others, and finishes
  nothing, since a finish needs the set that the node believes. The judge of the quiet tail
  does not judge such a matchmaker; it judges each member of the set in force, and rule 15 of
  `paros-controller` tells a member of the set in force that missed the publication. A
  member of the set in force that lost its store cannot activate on that order (it holds no
  bootstrap of the set): rule 15 orders the leader to tell it again at each evaluation while
  its feedback is fresh, a cost of one `Chosen` per beat of the controller, until rule 3b of
  `paros-controller` hands the set over off it (#1736; L28 says why such a store must stay
  down).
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
- **L28. A lost matchmaker store must not boot again empty under its id** (#1736). Only a
  bootstrap member of generation 0 is guarded: a store with no format mark boots inactive
  (#1670 (wiped matchmaker guard)). A member of a later set whose store is lost would boot
  `Fresh` and inactive, hold a duplicate `Bootstrap` of the set in force that the network
  delivers late, and activate it on a `Chosen` (which rule 15 of `paros-controller` orders
  again): it would then serve a registry without the registrations that
  it acked, and two majorities could miss each other. The deployment must keep such a
  matchmaker down for good (rule 3b of `paros-controller` then replaces it, as a silent
  member). paros-journal has an identity mark for a node, none for a matchmaker; journal-sim
  never loses a matchmaker store (a wipe of a matchmaker process is out of its contract). An
  identity mark for a matchmaker store would close it.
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
    under its id, and the controller moves the journal onto a spare. A matchmaker has no
    identity mark, so the deployment keeps a matchmaker with a lost store down, and rule 3b
    of `paros-controller` replaces it (L28). journal-sim never wipes the disk of a
    matchmaker process.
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
- **L30. A shrunk matchmaker set survives fewer faults until it grows back** (§4.8, the
  retarget with too few spares, Pierre 2026-12-12). When rot takes more matchmaker stores than
  there are spares, rule 3a of `paros-controller` finishes the handover toward the target
  without its silent members, while a majority of the target stays, and rule 3b hands the set
  in force over without its stuck members. The set in force then has fewer members than the
  operator chose last, and survives fewer faults: a set of two survives none. Rule 3b grows it
  back by one spare at a time once a spare answers and no member is stuck, up to
  `Policy::matchmakers`, the size of the set that the operator's last handover named. A set
  that the operator chose smaller never grows. That size is what the program tells its
  controllers, not a record of the journal (the size rules of L17): a controller that has not
  heard of the operator's last handover can grow the set to the old size. A fault that lands
  before the set grows back can still leave the set beyond repair; journal-sim's shard gate
  and consensus-sim's walk keep their faults inside what every set that may be in force
  survives.

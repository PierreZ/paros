# paros-consensus

The Paxos roles of paros as sans-IO state machines: no I/O, no clock, no randomness, and std
only. A caller, the **driver**, owns the sockets, the disk and the timers. The core computes
what to persist and what to send, and the driver does it. The same code runs in a test, in a
simulation, in a browser (wasm32) and behind a real network.

paros is a learning project. It is not for production. Releases go to crates.io as
`paros-consensus`, and through the `paros` facade as `paros::consensus`.

## What is in the crate

- **`ColocatedNode`**: one node that is proposer, acceptor and replica. It runs Multi-Paxos with
  a fixed membership, or Matchmaker Paxos when the configuration names matchmakers.
- **`ProxyLeader`** and **`ReplicaNode`**: the two other deployments of Compartmentalized
  Paxos. A proxy leader runs Phase 2 for the leader. A replica learns and serves reads, and
  never votes.
- **`Matchmaker`** and **`MatchmakerReconfigurer`**: the registry of Matchmaker Paxos and the
  handover of the matchmaker set.
- **The roles** that the deployments wire: `proposer::Proposer`, `acceptor::Acceptor`,
  `replica::Replica`, `reader::Reader`, `decree::Decree` and others. Each one is
  public, so a program can wire its own deployment. `decree::Decree` is single-decree Paxos
  for a one-shot decision (`examples/single_decree.rs`).
- **The contract** of a driver, in `contract`: `Message`, `WriteOp`, `Storage`, `Config`,
  `Limits`, and `MemStorage`, an in-memory disk for tests and examples.

## The driver loop

Give the node an input (`step` for a peer message, `tick` for time, `propose` for a batch of
client requests). Then drain its batch:

```rust
if node.needs_election_timeout() {
    node.set_election_timeout(random_ticks());     // 0. a new clock, at boot and after each reset
}
loop {
    let ready = node.ready();
    if ready.is_empty() {
        ready.advance();
        break;
    }
    disk.apply(ready.writes());                    // 1. persist, and fsync
    for (audience, message) in ready.messages() {  // 2. only then send
        for to in audience.resolve(&pool, me) {
            send(to, message.clone());
        }
    }
    for batch in ready.results() {                 // 3. the replica of a slot answers
        for reply in Unbatcher::scatter(batch.clone()) {  //    its clients
            answer_the_client(reply);
        }
    }
    ready.advance();                               // 4. release the batch
    node.advance_recovery();
}
```

Step 1 before step 2 is the rule that makes Paxos safe. A `Promise` or an `Accepted` that
leaves before its write is durable is a vote that a crash takes back. The rustdoc of the crate
root has this loop as a complete program with three nodes, and `examples/common/cluster.rs` has
it with a network, crashes, matchmakers, proxy leaders and replicas.

## The beat

The core sends each message one time. On each beat of its clock, a driver asks for the
re-sends to the matchmakers before `tick`, and drains the batch as above:

```rust
node.resend_matchmaking();            // the open campaign or probe request to the matchmakers
node.resend_gc();                     // the open garbage-collection request
node.tick();                          // the heartbeat, the election clock, CheckQuorum, recovery
```

A leader never sends an `Accept` again (Compartmentalized Paxos). When the log stalls for one
election timeout at the same first unchosen slot, `tick` heals it by a **new round**: a leader
opens one, and a follower sends `Message::Recover` to its leader. The new ballot gives each slot
the next proxy leader, and the next column of a grid after one round for each proxy leader. A dead
proxy or a dead acceptor costs up to three new rounds: in every other round the leader skips a
proxy that is behind in answering its beats, and a late column of a grid, and at most two rounds
in a row do not skip. When there is no proxy leader, the leader skips a late column in every
round. A proxy leader has no timer and sends nothing again: it fans out what it is handed,
folds the votes, and forgets every round below the leader's chosen watermark (which each
delegation and each beat of the leader carries) and every round of a lower ballot.

The two requests to the matchmakers come before `tick`, so that a request that this `tick`
opens does not leave two times. The other order is safe too: a matchmaker answers a request
that it gets again from its registry. Each call does nothing when nothing is open. A call that
a driver skips costs time only, never safety: a simulation skips calls to reach the rare paths.
Plain Multi-Paxos needs `tick` only. The election timeout is a call of its own,
`set_election_timeout` (below, "Time is the driver's"). `Cluster::tick` in
`examples/common/cluster.rs` is this beat.

Three things surprise a new user:

- **The log is a journal.** A `Write` is accepted only from the client that a `SetLeader`
  named, and only at the next position. The core judges nothing at `propose`: each node judges
  a command when its slot is applied, and the verdict is the `Outcome` in `ready.committed()`.
  A write on a journal with no writer is chosen by Paxos and refused by the journal.
- **Leadership is never durable.** A restart is `ColocatedNode::new` on the storage that the
  crash left, and the node boots as a follower.
- **Time is the driver's.** The core counts ticks. A driver draws a random election timeout
  (`set_election_timeout`) each time `needs_election_timeout()` is true, and calls `tick`. A
  node with no timeout never elects by itself: it only counts its ticks in
  `counters().ticks_without_election_timeout`. Stage 1 of `grow` elects by the clock. A test
  or a later stage calls `campaign` and needs no clock.

## Examples

Each example prints a trace and asserts each claim of it:

    nix develop --command cargo run -p paros-consensus --example grow

| Example | Shows |
|---|---|
| `single_decree` | `Decree` and `Acceptor`: Phase 1, P2c, Phase 2 for one value, and a restart |
| `grow` | one journal from three nodes to the whole deployment, on the toy cluster of `examples/common/cluster.rs` |

The stages of `grow`:

1. Three nodes elect a leader: the election timeout of node 1 runs out, and it campaigns. A
   client becomes the writer and appends; a retry, a wrong position and another uuid get their
   `Outcome`.
2. The leader crashes with a slot open. The new leader proposes again the value that a promise
   reported (P2c) and fills the slot that nobody reported with a `Noop`.
3. `reconfigure` grows the journal to five acceptors, and node 3 leaves: register at the matchmakers, Phase 1
   over the old and the new configuration.
4. `reconfigure` grows it to a 2×3 grid: one column decides a slot, and a row serves a read
   with no leader.
5. `reconfigure` adds two proxy leaders, which run Phase 2 for the leader, and two replicas,
   which learn the log and serve reads.
6. The matchmaker set hands over to a new set (`MatchmakerReconfigurer`).
7. The leader crashes in the full deployment. A new leader takes over, and garbage collection
   lets the matchmakers forget the old configurations.
8. Each deployment reports its `feedback` as plain data. The leader sees a crashed member miss
   its quorum windows.
9. A node restarts with no memory for old records (`Limits::window_bytes`). Its driver reads them
   from its disk (`recalls`, `recalled`) when the writer sends an old write again.

## Features

No feature changes a decision of the core.

| Feature | Default | Adds |
|---|---|---|
| `tracing` | on | `#[tracing::instrument]` spans on the entry points and the message handlers |
| `assertions` | on | coverage probes for a simulation (`moonpool-assertions`) |
| `serde` | off | `Serialize` and `Deserialize` on the public protocol types |

With `default-features = false` the crate has no dependency.

## Where to read next

- The rustdoc: `nix develop --command cargo doc -p paros-consensus --no-deps --open`.
- `AGENTS.md` in this folder: the map of the modules, and the rules for a change.
- [`specs/tla/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/): the TLA+ model of each Paxos flavor that the crate builds.
- `docs/knowledge/`: one card for each Paxos concept that paros uses.

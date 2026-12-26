# paros-journal

A replicated journal as a library. A program adds this crate, runs a few
tasks, and has a durable, ordered, fenced journal with four calls: write,
read, set leader and truncate. The journal is Matchmaker Paxos from
`paros-consensus`, as the core builds it.

The nodes and the matchmakers change. An operator moves the journal onto
spare nodes of the pool (`Handle::reconfigure`), retires the nodes that left
(`Handle::retire`), and asks a journal controller to hand the matchmakers
over to another set of the matchmaker pool (`Handle::hand_over_matchmakers`).
A journal controller (`task::run_controller`, the rules of `paros-controller`)
also acts with nobody watching: it replaces a node that stays silent, for
example a node whose disk was wiped, with a spare. It is the one owner of the
matchmaker set: it runs each handover itself, with no disk, finishes a
handover that an owner left, replaces a matchmaker that does not serve the
set, and tells the set in force to each party that missed it.
A wiped node never runs again under its id: its storage holds no identity
mark, and `run_node` refuses it. It answers that it is lost instead
(`task::run_lost_node`, `Feedback::Lost`), and the controller replaces it
before a node that may only restart.

The library does no I/O. `paros-journal-moonpool` implements its four traits
on moonpool: the network on moonpool-rpc and the storage on moonpool-journal.

The handle implements the trait of the four calls,
`paros_journal_port::Journal`. The libraries above a journal
(`paros-replicated-state-machine`, and later `paros-election`) depend on that trait, not on the
handle, so a client of parosd can take the place of the handle later.

`docs/design/journal-calls.md` says what each call
promises, each refusal, and what "no answer" means for the caller. The
limits of this version are in "The journal library" of
`docs/design/known-limits.md`: grids judged only in simulation, with one
silent member replaced at a time, a
lost matchmaker store that is not healed under its id, one journal for each
set of tasks, formats of version 0, and the simulation only (L29), with the
bounds of L21, L25 and L27.

## Reading order

1. `examples/journal.rs`: a program that is not paros. It runs three nodes,
   two spare nodes, three matchmakers, a spare matchmaker, a journal
   controller and one handle in one process, and makes the four calls. Then
   it moves the journal onto a spare node, hands the matchmakers over, and
   retires the node that left. Last, a node loses its disk, its machine
   comes back as the other spare, and the controller moves the journal onto
   it. The file is the story; `examples/common/` holds what a real program
   puts in its place: the storage and the network in memory, the clock, the
   random values, a small executor, and the machines that run the tasks.
2. `src/ports.rs`: the four traits that a program implements: the storage,
   the network, the clock and the random values. The library does no I/O
   and starts no runtime. The storage of a node or a replica also reads back an
   old record (`LearnedStorage`), because only the newest ones stay in memory
   (`WINDOW_BYTES` in `src/config.rs`).
   `src/measured.rs` wraps a storage or a network and counts what the task
   does with it, for any output of `paros-metrics`. `src/numbers.rs` has what a
   node and a controller know of themselves: the writes, the campaigns, and why a
   controller waits.
3. `src/handle.rs`: the four calls, their answers and their refusals, and
   the four calls of an operator: members, reconfigure, retire, hand over
   the matchmakers.
4. `src/task.rs` and `src/task/`: the tasks, one plain loop for each kind of
   role (a node, a matchmaker, a journal controller). The node and the
   matchmaker loops take one input, step their role, write the batch, and
   only then send. A role holds its inputs while a batch is in flight. A
   node also steps the peer messages and batches that already wait, and
   writes them in one batch (a group commit). A node and a replica keep a
   batch of learned slots alone in memory until the next batch that needs a
   sync, until 1,024 writes wait, or until the first beat after `Tunables::learned_wait`
   (`src/task/relaxed.rs`). The
   controller persists nothing: each beat it asks for feedback and carries
   the order of the rules; it runs the matchmaker handovers itself.
5. `src/wire.rs`: the ten calls of the protocol, which carry the types of
   `paros-consensus` as they are.
6. `src/config.rs`: the configuration of one journal: the pool of nodes,
   the first configuration, the matchmakers.
7. `src/shard.rs`: what the journal declares to a simulation with `shard!`:
   the nodes that hold its data now, and both sets during a move.

## A controller that restarts

A journal controller persists nothing, so a restart costs only time. It
forgets its view and holds until feedback arrives: it replaces a member
only once that member was silent for `silent_windows` windows of fresh
feedback, so a restart delays a heal by that much at most. The nodes report
whether a configuration named them, and the matchmakers report the nodes
they hold retired, so a restarted controller offers no node that left. It
may send once more a move that the leader refused as retired: one lost
order for each restart. Each run draws the id of its first call, so an
answer to an order of an earlier run at the same address matches no order
of the new run. Two controllers at one time are safe: the leader takes a
move only as a compare-and-set on the configuration in force.

The simulation that judges this crate is `crates/sim/journal-sim`.

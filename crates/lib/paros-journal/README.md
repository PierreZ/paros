# paros-journal

A replicated journal as a library. A program adds this crate, runs a few
tasks, and has a durable, ordered, fenced journal with four calls: write,
read, set leader and truncate. The journal is Matchmaker Paxos from
`paros-consensus`, as the core builds it.

This version runs in the simulation only (stage 1 of the journal plan): one
journal, a single writer, a majority, and a fixed set of matchmakers. The
nodes change: an operator moves the journal onto spare nodes of the pool
(`Handle::reconfigure`) and retires the nodes that left (`Handle::retire`).
A journal controller (`task::run_controller`, the rules of
`paros-controller`) does the same with nobody watching: it replaces a node
that stays silent, for example a node whose disk was wiped, with a spare. A
wiped node never runs again under its id: its storage holds no identity
mark, and `run_node` refuses it.

## Reading order

1. `examples/journal.rs`: a program that is not paros. It runs three nodes,
   two spare nodes, three matchmakers, a spare matchmaker, a journal
   controller and one handle in one process, on a storage and a network in
   memory, and makes the four calls. Then it moves the journal onto a spare
   node, retires the node that left, and hands the matchmakers over. Last,
   a node loses its disk, its machine comes back as the other spare, and the
   controller moves the journal onto it.
2. `src/ports.rs`: the four traits that a program implements: the storage,
   the network, the clock and the random values. The library does no I/O
   and starts no runtime.
3. `src/handle.rs`: the four calls, their answers and their refusals, and
   the three calls of an operator: members, reconfigure, retire.
4. `src/task.rs` and `src/task/`: the tasks, one plain loop for each kind of
   role (a node, a matchmaker, a journal controller). The node and the
   matchmaker loops take one input, step their role, write the batch, and
   only then send. A role holds its inputs while a batch is in flight. The
   controller persists nothing: each beat it asks for feedback and carries
   the order of the rules.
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

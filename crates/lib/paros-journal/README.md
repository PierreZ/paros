# paros-journal

A replicated journal as a library. A program adds this crate, runs a few
tasks, and has a durable, ordered, fenced journal with four calls: write,
read, set leader and truncate. The journal is Matchmaker Paxos from
`paros-consensus`, as the core builds it.

This version runs in the simulation only (stage 1 of the journal plan): one
journal, a single writer, a majority, and a fixed set of matchmakers. The
nodes change: an operator moves the journal onto spare nodes of the pool
(`Handle::reconfigure`) and retires the nodes that left (`Handle::retire`).

## Reading order

1. `examples/journal.rs`: a program that is not paros. It runs three nodes,
   a spare node, three matchmakers and one handle in one process, on a
   storage and a network in memory, and makes the four calls. Then it moves
   the journal onto the spare node and retires the node that left.
2. `src/ports.rs`: the four traits that a program implements: the storage,
   the network, the clock and the random values. The library does no I/O
   and starts no runtime.
3. `src/handle.rs`: the four calls, their answers and their refusals, and
   the three calls of an operator: members, reconfigure, retire.
4. `src/task.rs` and `src/task/`: the tasks, one plain loop for each kind of
   role. Each loop takes one input, steps its role, writes the batch, and
   only then sends. A role holds its inputs while a batch is in flight.
5. `src/wire.rs`: the nine calls of the protocol, which carry the types of
   `paros-consensus` as they are.
6. `src/config.rs`: the configuration of one journal: the pool of nodes,
   the first configuration, the matchmakers.
7. `src/shard.rs`: what the journal declares to a simulation with `shard!`:
   the nodes that hold its data now, and both sets during a move.

The simulation that judges this crate is `crates/sim/journal-sim`.

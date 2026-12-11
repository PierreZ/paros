# paros-journal

A replicated journal as a library. A program adds this crate, runs a few
tasks, and has a durable, ordered, fenced journal with four calls: write,
read, set leader and truncate. The journal is Matchmaker Paxos from
`paros-consensus`, as the core builds it.

This version runs in the simulation only (stage 1 of the journal plan): one
journal, a single writer, a majority, no change of members.

## Reading order

1. `examples/journal.rs`: a program that is not paros. It runs three nodes,
   three matchmakers and one handle in one process, on a storage and a
   network in memory, and makes the four calls.
2. `src/ports.rs`: the four traits that a program implements: the storage,
   the network, the clock and the random values. The library does no I/O
   and starts no runtime.
3. `src/handle.rs`: the four calls, their answers and their refusals.
4. `src/task.rs` and `src/task/`: the tasks, one plain loop for each kind of
   role. Each loop takes one input, steps its role, writes the batch, and
   only then sends. A role holds its inputs while a batch is in flight.
5. `src/wire.rs`: the eight calls of the protocol, which carry the types of
   `paros-consensus` as they are.
6. `src/config.rs`: the configuration of one journal.

The simulation that judges this crate is `crates/sim/journal-sim`.

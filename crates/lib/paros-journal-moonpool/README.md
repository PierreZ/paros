# paros-journal-moonpool

The moonpool side of `paros-journal`. The journal library reaches the
outside through four traits; this crate implements all four on
moonpool:

- the network, on moonpool-rpc with protobuf;
- the storage, on moonpool-journal: one journal (a bitcask) for each store
  of a task (`NodeStore`, `MatchmakerStore`), and a short list that a program
  keeps whole or loses whole (`EntryList`, the manifest of a machine);
- the clock and the random values, on the moonpool providers.

journal-sim judges this version under moonpool-sim only (stage 1 of the
journal plan); the example `journal_tokio` runs it once on real sockets
and a real disk, with no fault.
moonpool comes from one git commit until it publishes, so the crate does
not publish yet.

## How a program uses it

1. It creates its own moonpool-rpc runtime (`RpcDriver::listen`) and polls
   the driver. The journal never opens a port and never chooses an address.
2. It calls `JournalRpc::register` once on the handle of that runtime. This
   registers one well-known endpoint for each kind of packet.
3. It writes the address of each task in the configuration of the journal
   as `ip:port/task` (`address(socket, "node-1")`). One runtime can carry
   many tasks: the name after the socket picks the task.
4. It gives each task, and each handle, its network:
   `JournalRpc::network(&config, &address)`. `JournalRpc::traffic` gives the
   bytes that it sent and received.

The endpoints are well-known, so a task keeps its address across a
restart. They are public: there is no tenant and no token.

One runtime can carry many journals. The journal id and the task name pick
the mailbox together, so two journals may use the same task names on the
same socket. A runtime fixes its frame when it starts, and
`JournalRpc::network` refuses a journal whose largest packet is above it.
So **a cell fixes the write limits once, for all its journals**, and sizes
the frame for the largest pool of a journal.

## The protocol

Each packet is one protobuf `Envelope`: the journal id, the task that the
packet goes to, and the packet in the encoding of the core (`postcard` over
the `serde` derives of `paros-consensus`). The packets are fifteen
one-way methods: a message between nodes; match, clean up and reconfigure to
a matchmaker, and its answer; the read of a handle; the call of an operator
or a controller (read the members, reconfigure, retire, hand over the
matchmakers, step down, publish a matchmaker set); the answer of a node to a handle;
the question of a journal controller and the feedback of a task; and the
request path (a request to a batcher, a batch to the leader, a batch given
back, the results of a slot, the reply to a client). A full protobuf description of each field waits for
the freeze of the formats.

## Faults

`RpcNetwork` sends each packet as a one-way moonpool-rpc request, with the
contract of FoundationDB's `RequestStream::send`: delivered zero or one
time, in order on its connection. moonpool loses packets, cuts and
replaces connections, and order breaks across a new connection and across
packet kinds. The journal resends on its own timeouts, so it also sees its
own repeats. No fault point adds a repeat or a reorder that TCP cannot
make.

A packet of the journal always fits one frame of moonpool-rpc. The
journal limits each write (`Tunables::write_records`, `write_bytes`:
1,024 records and 10 MB by default) and refuses a larger one with
`TooLarge`. `rpc_config` sizes the frame and the queues of the runtime
from those limits, and `JournalRpc::network` refuses a journal whose
largest packet does not fit the frame (§2.7 of [`docs/architecture/` at 7c5f3ab](https://github.com/PierreZ/paros/tree/7c5f3ab/docs/architecture)).
The control packets are bounded too: the registry pages of a campaign and
of a handover of the matchmakers, and the leader feedback, each hold at
most `Limits::registry_page` configurations. The retired nodes of a
registry travel whole, counted as at most `RETIRED_PER_POOL` ids for each
member of the pool (L21 of `docs/design/known-limits.md`). A packet above
the frame is refused with `PacketTooLarge`, never sent to be lost. This holds when
every runtime that carries a task of the journal uses `rpc_config` of that
journal: a runtime with a smaller frame drops a large packet. A task that
does not keep up loses packets, never memory: its mailbox holds at most
`MAILBOX_PACKETS` packets and `MAILBOX_FRAMES` frames of bytes. L27 of
`docs/design/known-limits.md` lists these bounds and the bounds of the stores.

## Reading order

1. `examples/journal_sim.rs`: one journal on three machines under
   moonpool-sim, and a program that makes the four calls.
2. `src/network.rs`: `JournalRpc` and `RpcNetwork`.
3. `src/methods.rs`: the envelope and the methods.
4. `src/storage.rs` and its modules: the three stores and the crash rule.
5. `src/address.rs` and `src/time.rs`.
6. `tests/two_journals.rs`: two journals on the same machines, with a crash.

The simulation that judges this crate with the journal is
`crates/sim/journal-sim`.

# paros-client

The client of a parosd cell. It creates a tenant and its journals, lists them,
and opens one by name to write it and to read it. The rules of a cell and the
reading order are in `crates/lib/paros-control`, and the design is in
`docs/design/cell.md`.

- `Client::create_tenant(name)` creates a tenant, and `Client::tenants()`
  lists them. `Client::tenant(name)` gives a `Tenant`, with the calls below.
- `Tenant::create(name)` draws a request id and answers the id of the journal.
  `Tenant::create_as` takes the request id of the program.
- `Tenant::list()` answers every journal of the tenant.
- `Tenant::journal(name)` opens a `Journal`, to write it and to read it.
- `Tenant::open(name)` answers a `Handle` of paros-journal with its four
  calls. The calls of both go to the journal, never through the cell.
- `Tenant::describe(name)` answers the machines that the cell booked for the
  journal.

A journal has one writer. `Journal::take_over` makes the program that writer,
in the place of the one before, and `Journal::write` writes at the end of the
journal. The program that lost its place gets `JournalError::Deposed` at its
next write, and decides itself whether to take over again. `Journal::read`
reads page after page. A call with no answer goes again, unchanged, and the
journal takes a write one time. A write that ends with `JournalError::NoAnswer`
or `JournalError::Open` can be there, now or later. To know, take the journal
over, then read it: `src/journal.rs` says why.

What a `Client` created is in each of its later answers, from any machine.

`Client::init(limits)` forms a cell from the machines of the client. It gives
one plan to all of them. A run that stopped in the middle is finished by the
next one. `src/init.rs` explains why two machines never keep two plans.

The program owns the moonpool-rpc runtime. It runs with `rpc_config`, whose
frame carries the largest write of the cell.

`Calls` is the layer below: it finds the service, sends the call, and repeats
it until a machine answers. A machine of the cell uses it too. moonpool-rpc
delivers a call at most once and never repeats it. Every call of a cell is
safe to repeat, so `Calls` repeats it, after a new `WhereIs`.

`examples/client.rs` is a program that uses a cell under moonpool-sim. It
writes a journal and reads it. Run it with
`cargo run -p paros-client --example client`.

## The election

`election::Election` makes one leader of the programs that share a journal
with many writers. `lead()` waits for the turn and gives a `Term`, and
`Term::lost()` keeps the turn and says when it is lost. `leader()` says who
leads, and a program that is no candidate can ask it. `resign()` gives the
turn to the next one at once. The data of a candidate, its address for
example, is in the answer of `leader()`.

The rules are in `docs/design/cell.md`, "The election".
`examples/election.rs` elects a leader among three machines under
moonpool-sim: `cargo run -p paros-client --example election`.

## Limits

- A term is not a lock: a leader that was stopped can go on for a moment after
  another one took over. What it changes outside of the journal of the
  election needs a fence, such as `SetLeader` of a journal with one writer.
- On a slow journal with many candidates, the checkpoint of the leader can
  come second each time. Then the journal of the election grows, and the
  leader loses its lease again and again: #1988 (the checkpoint of the leader
  never counts).
- The client gives up after `Patience::rounds` rounds. A `create` may then
  have an effect: `create_as` with the same request id goes on.
- A call of a `Journal` with no answer opens the journal again one time, with
  the machines that the cell knows then, and is tried for as long again.
- `Client::init` needs an answer from every machine. When a majority of the
  first members of a journal lost their disks before it ended, it gives
  `InitError::LostMajority`, and each later run gives it too. The journals can
  still run, if they moved to their spares in time. Else the operator empties
  the machines and starts again.
- The cell has no access token: a tenant is a name space, not a wall.

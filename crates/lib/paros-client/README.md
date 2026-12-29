# paros-client

The client of a parosd cell. It creates a tenant and its journals, lists them,
and opens one by name to write it and to read it. The rules of a cell and the
reading order are in `crates/lib/paros-control`, and the design is in
`docs/design/cell.md`.

- `Client::create_tenant(name)` creates a tenant, and `Client::tenants()`
  lists them, with their owners. A tenant is born with the namespace `default`.
- `Client::create_namespace(path)` creates another one, and
  `Client::namespaces(tenant)` lists them. `Client::namespace(path)` gives a
  `Namespace`, with the calls below.
- `Namespace::create(name)` draws a request id and answers the id of the journal.
  `Namespace::create_as` takes the request id of the program.
- `Namespace::list()` answers every journal of the namespace.
- `Namespace::journal(name)` opens a `Journal`, to write it and to read it.
- `Namespace::open(name)` answers a `Handle` of paros-journal with its four
  calls. The calls of both go to the journal, never through the cell.
- `Namespace::describe(name)` answers the machines that the cell booked for the
  journal.

The tenant `paros` holds the journals of Paros itself. A person reads them by name.
A `Journal` on one of them ends each call that changes it with
`JournalError::OfParos`, and `Namespace::open` gives no `Handle` on it.

A new journal takes the records of everyone: `Journal::append` writes at its
end. After `JournalError::NoAnswer`, `Journal::settle` asks for the outcome of
that append again. The same records in a new append can be there two times, also
when the program starts again: it reads the journal first.

One program can claim the journal. `Journal::take_over` makes the program the
writer, in the place of the one before, and `Journal::write` writes at the end
of the journal. An append then gets `JournalError::Claimed`, until
`Journal::release` opens the journal to everyone. The program that lost its place gets `JournalError::Deposed` at its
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

`Universe` is the client of many cells. It reads the map of the universe from any machine, and
`Universe::call(path, call)` runs `call` with the `Client` of the cell that has the namespace
`path`. When a machine says "not here", one of the two maps is old: `Universe` reads the map
again, or waits for that machine, and runs `call` again, until its patience ends.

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
  election needs a fence, such as `Journal::take_over` of the journal that it writes.
- A call goes on until the cell answers. A program that owes an answer to a person sets
  `Patience::total`, and the client gives up after it. A `create` may then
  have an effect: `create_as` with the same request id goes on.
- An open `Journal` learns by itself where its tasks go. With a `Patience::total`, a call
  with no answer also opens the journal again one time, with the machines that the cell
  knows then, and is tried for as long again. It does not do so while the outcome of an append is unknown: only the open handle can
  hear that outcome. When every machine that the handle knows is gone, a call
  with no `Patience::total` does not end. So such a program sets one, or its own limit, then
  drops the `Journal`, opens a new one and reads it.
- `Client::init` needs an answer from every machine. When a machine lost its
  disk after it took the plan, the two journals of the cell must show that they
  go on without it: each one answers a read, is in no move, and enough of its nodes and
  matchmakers in force run for a new leader. Else init gives
  `InitError::NotHealed`. A cell that has no leader at that moment gets it too,
  so the operator tries again before they empty the machines.
- The cell has no access token: a tenant is a name space, not a wall.

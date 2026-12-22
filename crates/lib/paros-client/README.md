# paros-client

The client of a parosd cell. It creates a journal, lists the journals and
opens one by name. The rules of a cell and the reading order are in
`crates/lib/paros-control`.

- `Client::create(name)` draws a request id and answers the id of the
  journal. `Client::create_as` takes the request id of the program.
- `Client::list()` answers every journal.
- `Client::open(name)` answers a `Handle` of paros-journal with its four
  calls. They go to the journal, never through the cell.
- `Client::describe(name)` answers the machines that the cell booked for the
  journal.

The program owns the moonpool-rpc runtime. It runs with `rpc_config`, whose
frame carries the largest write of the cell.

`Calls` is the layer below: it finds the service, sends the call, and repeats
it until a machine answers. A machine of the cell uses it too. moonpool-rpc
delivers a call at most once and never repeats it. Every call of a cell is
safe to repeat, so `Calls` repeats it, after a new `WhereIs`.

`examples/client.rs` is a program that uses a cell under moonpool-sim. Run it
with `cargo run -p paros-client --example client`.

## Limits

- The client gives up after `Patience::rounds` rounds. A `create` may then
  have an effect: `create_as` with the same request id goes on.
- The cell has no access token.

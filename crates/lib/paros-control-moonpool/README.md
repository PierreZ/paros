# paros-control-moonpool

The calls of a parosd cell on moonpool-rpc, and the client. The rules of a
cell, the reading order and the decisions are in `crates/lib/paros-control`.

## The calls

| Service | Where | Calls |
|---|---|---|
| `WhereIs` | a fixed endpoint, on every machine | where the two others are |
| `Catalog` | every machine | `open`, `list` |
| `Controller` | the machine of the controller | `create`, `register` |

`Catalog` and `Controller` are typed interfaces with dynamic references. A
reference carries the identity of the process that made it, so it never
reaches a later process at the same address. moonpool-rpc delivers a call at
most once and never repeats it. Every call here is safe to repeat, and the
client repeats it, after a new `WhereIs`.

## The client

- `Client::create(name)` draws a request id and answers the id of the
  journal. `Client::create_as` takes the request id of the program.
- `Client::open(name)` answers a `Handle` of paros-journal with its four
  calls. They go to the journal, never through the cell.
- `Client::list()` answers every journal.
- `Client::register(machine, socket)` brings a machine in the cell.

The program owns the moonpool-rpc runtime. It runs with `rpc_config`, whose
frame carries the largest write of the cell.

## Limits

- The endpoints are public: the cell has no access token.
- A machine reads the control journal to its end before it answers `open` or
  `list`. The program that serves the calls must do it; `src/answer.rs` only
  turns a state into an answer.
- The client gives up after `Patience::rounds` rounds. A `create` may then
  have an effect: `create_as` with the same request id goes on.

## Reading order

1. `src/service.rs`: the calls and their messages.
2. `src/client.rs`: the client.
3. `examples/cell_sim.rs`: a client of three machines under moonpool-sim. Run
   it with `cargo run -p paros-control-moonpool --example cell_sim`.
4. `src/answer.rs`: the answer to each call, from the state of the cell.
5. `tests/calls.rs`: one test for each rule of the answers.

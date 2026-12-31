# paros-control

The rules of a parosd cell, as pure code: no clock, no I/O, no random value.
The crate holds the commands of a cell, the state that they build, the
placement of a journal, and what each machine must run.

The design of the whole cell, with its decisions and its limits, is in
`docs/design/cell.md`. The calls, the client and the machine are in the crates
above this one.

## Reading order

1. `examples/cell.rs`: a cell of five machines from its birth to a new
   controller. Run it with `cargo run -p paros-control --example cell`.
2. `src/cell/command.rs`: the five commands (`Register`, `CreateTenant`,
   `CreateNamespace`, `Create`, `Seat`), their answers and refusals.
3. `src/cell/state.rs`: the state, and the rule of each command.
   `src/cell/tenant.rs`: a tenant, its namespaces and their journals.
4. `src/cell/shape.rs`: the quorum system of a journal and the count of each
   role. Then `src/cell/placement.rs` and `src/cell/team.rs`: which machines
   carry a new journal, and the copysets that the journals share.
5. `src/cell/machine.rs`: the manifest, and `work`, what a machine runs.
6. `src/cell/reign.rs`: when the controller may write, rule by rule. Then
   `src/cell/health.rs`: which machines answer. `src/cell/balance.rs`: which task
   moves so that the machines carry the same (nothing calls it yet).
7. `src/cell/description.rs`: the one function that builds a `JournalConfig`.
8. `tests/`: one test for each rule.
9. `crates/lib/paros-protocol/src/lib.rs`: the calls and their messages.
10. `crates/lib/paros-client/examples/client.rs`: a program that uses a cell,
    then `crates/lib/paros-client/src/client.rs`.
11. `crates/bin/parosctl/src/lib.rs`: the commands and what they print.
12. `crates/bin/parosd/examples/cell.rs`: a program against five real machines,
    one of which dies.

`src/cell/plan.rs` (what `cell init` gives to each machine), `src/cell/id.rs`
and `src/cell/bytes.rs` hold small types and the bytes. They can wait.

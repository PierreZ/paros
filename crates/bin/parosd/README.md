# parosd

The machine of a parosd cell. Today the crate is a library with two parts, and
no program:

- `src/answer.rs`: the answer to each call of a cell, a pure function of the
  state that the machine holds.
- `src/join.rs`: the call that brings a machine in the cell.

The loop of a machine comes next. The rules of a cell are in
`crates/lib/paros-control`.

`examples/cell_sim.rs` runs `parosctl` against a cell of three played machines
under moonpool-sim. The controller dies after it wrote a journal and before it
answers. Run it with `cargo run -p parosd --example cell_sim`.

## Limits

- A machine must read the control journal to its end before it answers `open`
  or `list`. The loop must do it: `src/answer.rs` only turns a state into an
  answer.

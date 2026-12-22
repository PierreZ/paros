# parosd

The machine of a cell. Layer 9 of `scripts/layers.sh`: it stands on
paros-client, because a machine finds the controller as a client does.

- `src/answer.rs` → the answers, pure functions of `Option<&Cell>`. `None`, or a
  copy below the position of the request, is `NotReady`, never `NotFound`.
  `where_is` takes the controller from its caller: the election knows it.
- `src/join.rs` → `plan`, `register`, `JoinError`.
- `examples/cell_sim.rs` → real calls, a real client and real commands, with
  played machines. The `checks` job runs it.
- `tests/answers.rs` → one test for each rule of the answers.

Rules: the root `AGENTS.md`.

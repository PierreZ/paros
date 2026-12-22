# paros-control-moonpool

The calls of a cell on moonpool-rpc, and the client. Layer 7 of
`scripts/layers.sh`, because it stands on paros-journal-moonpool (layer 6).

- `src/service.rs` → `WhereIs` (the one well-known endpoint), the
  interfaces `Catalog` and `Controller` (`moonpool_rpc::service`), their
  protobuf messages and `Status`. The ids start with "pc" (`0x7063`), the
  ones of the journal with "pj".
- `src/answer.rs` → the answers, pure functions of `Option<&Cell>`. `None`
  is `NotReady`, never `NotFound`.
- `src/client.rs` → `Client`, `Patience`, `ClientError`, `rpc_config`. The
  client keeps no reference between two calls.
- `examples/cell_sim.rs` → real calls and a real client, played machines.
  The `checks` job runs it.

A value of paros-control crosses the wire in its own bytes
(`Description::to_bytes`, `Plan::to_bytes`), so one reader checks it.
A generated handler returns a `Send` future, and the futures of
`paros-journal-port::Journal` are not: a machine on a real journal pulls the
requests with `next` of the generated server.

Rules: the root `AGENTS.md`. If moonpool-rpc lacks something, fix it in its
own moonpool pull request.

# paros-protocol

The wire protocol of a cell. Layer 6 of `scripts/layers.sh`: it depends on
moonpool-rpc and prost, and on no crate of paros.

- `src/lib.rs` → `WhereIs` and `Beat` (the well-known endpoints), the interfaces
  `Catalog`, `Formation` and `CellController` (`moonpool_rpc::service`), their messages,
  `Status` and `Health`. The ids start with "pc" (`0x7063`), the ones of the
  journal with "pj".

The first value of an enumeration is what an empty message says, so it is the
one that promises nothing: `NotReady`, `Unknown`. A value of paros-control
crosses the wire in its own bytes, so one reader checks it. A generated
handler returns a `Send` future, and the futures of
`paros-journal-port::Journal` are not: a machine on a real journal pulls the
requests with `next` of the generated server.

Rules: the root `AGENTS.md`.

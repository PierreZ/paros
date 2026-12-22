# paros-protocol

The calls of a parosd cell on moonpool-rpc, and their protobuf messages. The
crate has no rule and depends on no other crate of paros.

| Service | Where | Calls |
|---|---|---|
| `WhereIs` | a fixed endpoint, on every machine | where the two others are |
| `Catalog` | every machine | `open`, `list` |
| `CellController` | the machine of the controller | `create`, `register`, `health` |

`Catalog` and `CellController` are typed interfaces with dynamic references. A
reference carries the identity of the process that made it, so it never
reaches a later process at the same address.

`health` answers "unknown" for a machine that the controller did not check
yet. No code checks a machine today.

The client is in `crates/lib/paros-client`, and the answers are in
`crates/bin/parosd`. The packets of one journal are in
`crates/lib/paros-journal`.

## Limits

- The endpoints are public: the cell has no access token.

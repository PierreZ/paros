# paros-protocol

The calls of a parosd cell on moonpool-rpc, and their protobuf messages. The
crate has no rule and depends on no other crate of paros.

| Service | Where | Calls |
|---|---|---|
| `WhereIs` | a fixed endpoint, on every machine | where the others are |
| `Beat` | a fixed endpoint, on every machine | which candidates of the election are alive |
| `Catalog` | every machine | `open`, `list`, `list_namespaces`, `list_tenants`, `plan`, `report`, `machines` |
| `Formation` | every machine | `identify`, `form` |
| `CellController` | the machine of the controller | `create_tenant`, `create_namespace`, `create`, `register`, `health` |

`Catalog`, `Formation` and `CellController` are typed interfaces with dynamic references. A
reference carries the identity of the process that made it, so it never
reaches a later process at the same address.

`identify` and `form` are the calls of `cell init`. A machine takes one plan in
its life, under the ticket of its last `identify` answer.

`plan` gives a new machine the plan of the cell, and the newest
descriptions of the two journals of the cell. `report` says what the machine
does and how busy it is, and `machines` names the machines of the cell, from the copy that the
machine has. None of them needs a controller.

The answer of `create_tenant`, `create_namespace` and `create` carries the position
of the record. `open` and the three lists can name a position: a machine that did
not read it answers `NotReady`.

`create`, `open` and `list` name a tenant and a namespace. A tenant of a list and the
answer of `open` say whether it belongs to Paros (`of_paros`), and a namespace of a
list says whether it stays in its cell (`pinned`). So no caller guesses from a name.

A candidate can register `CellController` before it leads. It answers
`NotReady` until then.

`health` answers "not ready" until the controller asked every machine one time.
It answers "unknown" for a machine that never answered this controller, and did
not miss enough rounds to be silent. The position and the tasks of a machine are those of its last report.

The client is in `crates/lib/paros-client`, and the answers are in
`crates/bin/parosd`. The packets of one journal are in
`crates/lib/paros-journal`.

## Limits

- The endpoints are public: the cell has no access token.

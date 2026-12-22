# paros-client

The client of a cell on moonpool-rpc. Layer 7 of `scripts/layers.sh`, because
it stands on paros-journal-moonpool (layer 6).

- `src/client.rs` → `Client`, `Tenant`, `ClientError`, `rpc_config`. Only the calls of a
  user: a call of a machine, such as `register`, lives in parosd.
- `src/journal.rs` → `Journal`, `Receiving`, `JournalError`: the one writer of a
  journal. A write whose outcome is not certain ends its place: keep that when
  you change it. `crates/bin/parosd/tests/journal_calls.rs` judges it on real
  machines.
- `src/init.rs` → `Client::init`, `Formed`, `InitError`: `cell init`. The
  module text holds the argument for one plan.
- `src/forming.rs` → what a cell that forms, or a new journal, declares to a simulation
  (`shard!`): the ids that a plan or a booking names are data before a store exists. It
  does nothing in production.
- `src/calls.rs` → `Calls`, `Patience`, `CallError`. It keeps no reference
  between two calls.
- `examples/client.rs` → a program that uses a cell. The machines are
  played, and they run the real tasks of one journal.
  The `checks` job runs it.
- `tests/wire.rs` → the addresses, the frame size and the fixed ids agree with
  those of paros-journal-moonpool.

Rules: the root `AGENTS.md`. If moonpool-rpc lacks something, fix it in its
own moonpool pull request.

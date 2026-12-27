# paros-client

The client of a cell on moonpool-rpc. Layer 7 of `scripts/layers.sh`, because
it stands on paros-journal-moonpool (layer 6).

- `src/client.rs` → `Client`, `Namespace`, `ClientError`, `rpc_config`. Only the calls of a
  user: a call of a machine, such as `register`, lives in parosd.
- `src/universe.rs` → `Universe`: the client of the cell that has a namespace, by the map. It
  runs a call again only after "not here".
- `src/journal.rs` → `Journal`, `Receiving`, `JournalError`: an open
  journal, its appends and its one writer. A write whose outcome is not certain
  ends the place of the writer. An append whose outcome is not certain keeps its
  ticket, and the journal does not open again before it settles. Keep both when
  you change it. `crates/bin/parosd/tests/client/journal_calls.rs` judges it on
  real machines.
- `src/init.rs` → `Client::init`, `Formed`, `InitError`: `cell init`. The
  module text holds the argument for one plan.
- `src/forming.rs` → what a cell that forms, or a new journal, declares to a simulation
  (`shard!`): the ids that a plan or a booking names are data before a store exists. It
  does nothing in production.
- `src/connect.rs` → `connect`, the runtime and the clients of a program, on any
  providers. parosctl and paros-bench use it.
- `src/calls.rs` → `Calls`, `Patience`, `CallError`. It keeps no reference
  between two calls.
- `src/follower.rs` → `Follower`, beside each open handle: it asks for a newer description
  of the journal, and tells the handle where the helpers are.
- `src/decided.rs` → what a controller of a journal decided, to the messages and back.
- `src/load.rs` → the load of a machine, to the messages and back.
- `src/election.rs` → `Election`, `Term`, `Lease`, `Config`: the election of one
  leader on a journal with many writers. It is the only module that does not
  go through a cell. `election/state.rs` (the fold and its rules),
  `election/command.rs` (the bytes), `election/register.rs` (what a machine keeps in
  memory of the beats) and `election/pulse.rs` (who is silent, how long a beat counts, which
  registers come next) are pure: the caller gives the time. `election/registers.rs` is
  the call of a register, and `election/beats.rs` runs the calls.
  `crates/sim/election-sim` judges it, so a change of a rule changes
  the second copy of the rules there too.
- `examples/client.rs` → a program that uses a cell. The machines are
  played, and they run the real tasks of one journal.
  `examples/election.rs` → three machines elect a leader. The `checks` job runs
  both.
- `tests/wire.rs` → the addresses, the frame size and the fixed ids agree with
  those of paros-journal-moonpool.

Rules: the root `AGENTS.md`. If moonpool-rpc lacks something, fix it in its
own moonpool pull request.

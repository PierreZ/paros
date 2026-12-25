# parosctl

The commands of a cell. Layer 8 of `scripts/layers.sh`: it stands on
paros-client and the crates below it, never on parosd.

- `src/lib.rs` → `Cli`, `Reach`, `Command`, `Command::run`. `run` answers the
  text and prints nothing, so a simulation reads it.
- `src/program.rs` → `program::run`: the network runtime, the client and one
  command, on any providers. `src/main.rs` → tokio, the two outputs and the
  exit code, and nothing else.
- `src/data.rs` → `write`, `claim`, `release` and `read`: the calls and their
  text. `writer`: the call of `show`.
- `src/show.rs` → `show`: who writes a journal, the machines of each role of
  a journal, from its booking, and which machines answer as the booked ones. It
  is pure.
- `src/status.rs` → what `status` says: `Facts`, `report`, `print`,
  `print_details`. It is pure: a call never goes in this file.
- `src/status/gather.rs` → the calls of `status`, which fill `Facts`, and `who`,
  which `show` takes too. A call with no answer leaves its fact unknown. `crates/sim/parosd-sim` judges it.
- `tests/status.rs` → each rule of `status` from facts made by hand, and its
  two texts.
- `tests/commands.rs` → the grammar and the text of each command.
  `crates/bin/parosd/tests/client/` runs the commands on machines.

The output has the style of `fdbcli`: short sections, one `name - value` on
each line, addresses and names in place of ids. A fact that a command could
not read prints as unknown.

Rules: the root `AGENTS.md`.

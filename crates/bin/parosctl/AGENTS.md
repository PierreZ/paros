# parosctl

The commands of a cell. Layer 8 of `scripts/layers.sh`: it stands on
paros-client only, never on parosd.

- `src/lib.rs` → `Cli`, `Reach`, `Command`, `Command::run`. `run` answers the
  text and prints nothing, so a simulation reads it.
- `src/program.rs` → `program::run`: the network runtime, the client and one
  command, on any providers. `src/main.rs` → tokio, the two outputs and the
  exit code, and nothing else.
- `tests/commands.rs` → the grammar and the text of each command.

The output has the style of `fdbcli`: short sections, one `name - value` on
each line, addresses and names in place of ids. A fact that a command could
not read prints as unknown.

Rules: the root `AGENTS.md`.

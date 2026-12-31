# parosctl

The commands of a cell. Layer 8 of `scripts/layers.sh`: it stands on
paros-client and the crates below it, never on parosd.

- `src/lib.rs` → the grammar (`Cli`, `Reach`, `CellReach`, `Command` and the commands of each
  thing), `Command::run`, the errors with their code and next step, and `Answer`:
  the text for a person and the JSON for a program.
- `src/program.rs` → `program::run`: the network runtime, a `Client` of the nodes
  that a person names, a `Universe` and one command, on any providers. `src/main.rs` →
  tokio, the two outputs and the exit code, and nothing else. What only it needs is
  in the feature `program`: the library also builds for the browser.
- `src/data.rs` → `journal write`, `claim`, `release` and `read`: the calls and their text.
- `src/history.rs` → `cell history`: the records of the control journal of the cell, as
  decisions. `report` is pure, and `show` makes the calls.
- `src/status.rs` → what `status` knows: `Facts` and `report`. It is pure: a call
  never goes in this file.
- `src/status/views.rs` → what each level of `status` prints: `view` and `cell`. It
  is pure too.
- `src/status/layout.rs` → `Page`: the one layout of all the levels, the one of
  `fdbcli status`.
- `src/status/issue.rs` → `IssueName`, the names of the issues for a script, and `Issue`.
  `ISSUES.md` lists the names, and a test compares the two.
- `src/status/waits.rs` → what each controller of a journal does or waits for, in text and JSON.
- `src/status/load.rs` → how each level prints the load of a node.
- `src/status/gather.rs` → the calls of `status`, which fill `Facts`. A call with no
  answer leaves its fact unknown. `crates/sim/parosd-sim` judges it.
- `tests/status.rs` → each rule of `status` from facts made by hand, and the text
  and the JSON of each level.
- `tests/history.rs` → the text and the JSON of `cell history` from records made by hand.
- `tests/commands.rs` → the grammar and the text of each command.
  `crates/bin/parosd/tests/client/` runs the commands on machines.

Rules of the command line:

- A command is a thing and an action (`journal create`, `cell status`). A new command
  goes below its thing. A line with the action first is refused, with a hint that names
  the order: no old path stays.
- Each line of the output, and each error, names the thing that it is about, by its
  name or address and never by an id. A cell and a universe have no name, so their
  id is it.
- Each command has its answer in JSON (`--json`) with the same facts, and each error
  has a code. A person can change the text, a program reads the JSON.
- The name of an issue of `status` never changes its meaning. A new meaning is a new name,
  with its row in `ISSUES.md` and its test.
- A command on a name takes `--universe`. `--cell` is only for a command on nodes.
- An error says the next step when there is one.
- A fact that a command could not read prints as `unknown`, and `null` in JSON.
- The text says "node" for a machine of the cell, and "acceptor" for a node of a
  journal.

Rules: the root `AGENTS.md`.

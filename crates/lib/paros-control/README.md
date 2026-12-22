# paros-control

The control level of parosd. A **cell** is a group of machines that serves
journals by name: a client creates the journal `orders`, opens it, and then
reads and writes it with no help from the cell.

The crate is pure: no clock, no I/O, no random value. It holds the commands
of a cell, the state that they build, the placement of a journal, and what
each machine must run. The program
that runs a machine does not exist yet.

The crates of a cell have the shape of those of FoundationDB:

| Crate | What it holds | In FoundationDB |
|---|---|---|
| `paros-control` | the rules of a cell, pure | the rules of data distribution |
| `paros-protocol` | the calls of a cell and their messages | the interfaces in `fdbclient` |
| `paros-client` | the client: create, list, open | `fdbclient` |
| `parosd` | the machine: today only its answers | `fdbserver` |
| `parosctl` | the commands and what they print | `fdbcli` |

## How a cell works

- **One control journal.** The state of the cell is the fold of one paros
  journal. Every machine reads it and holds the same state. The cell books
  this journal on its first machines.
- **One controller at a time.** The writer of the control journal is the
  controller. It answers `create` and `register`, and writes a renewal at a
  fixed interval. The renewal tells where it answers. How a machine becomes
  the controller is provisional: #1909 (the election) decides it, and whether
  the command `Renew` stays.
- **No order to a machine.** A machine compares the state with its own
  manifest and starts what the state books on it.
- **A machine starts from its own disk.** Its manifest names the tasks that
  it runs, with their configurations. A cell that restarts as a whole comes
  back with no controller.
- **A journal heals itself.** Each journal has its own controllers and up to
  two spare nodes and two spare matchmakers. The cell controller does not
  take part.

## Reading order

1. `examples/cell.rs`: a cell of five machines from its birth to a new
   controller. Run it with `cargo run -p paros-control --example cell`.
2. `src/cell/command.rs`: the three commands, their answers and refusals.
3. `src/cell/state.rs`: the state, and the rule of each command.
4. `src/cell/placement.rs`, then `src/cell/team.rs`: which machines carry a
   new journal, and the copysets that the journals share.
5. `src/cell/machine.rs`: the manifest, and `work`, what a machine runs.
6. `src/cell/description.rs`: the one function that builds a `JournalConfig`.
7. `tests/cell.rs`: one test for each rule.
8. `crates/lib/paros-protocol/src/lib.rs`: the calls and their messages.
9. `crates/lib/paros-client/examples/client.rs`: a program that uses a cell,
   then `crates/lib/paros-client/src/client.rs`.
10. `crates/bin/parosctl/src/lib.rs`: the commands and what they print.
11. `crates/bin/parosd/examples/cell_sim.rs`: the commands against a cell
    whose controller dies.

`src/cell/plan.rs`, `src/cell/id.rs` and `src/cell/bytes.rs` hold small
types and the bytes. They can wait.

## Decisions

1. **The rules are pure.** The calls, the client and the machine are in the
   crates above `paros-control`.
2. **The record carries the placement.** The controller chooses the machines
   and writes them in the command. The state only checks them. A later
   version can place in another way, and old records keep their meaning.
3. **One counter gives every id.** Journals, nodes, matchmakers and
   controllers of journals share it, so an id is never used again in the
   whole cell.
4. **A new machine at a known address replaces the old one.** A machine that
   lost its disk comes back with a new id. The cell gives the old id no new
   journal. The old bookings stay, and the spares of each journal heal them.
5. **Journals share copysets.** See the next section.
6. **Two services and one fixed call.** Every machine serves `open` and
   `list`. Only the controller serves `create`, `register` and `health`. The fixed
   call `WhereIs` gives a reference to both. The reference of the controller
   dies when its machine stops being the controller, or restarts.

## Copysets

A journal is lost when two of its three members lose their disks. With a free
choice of machines, many journals use every group of three, and any two
machines that fail together lose a journal. So the journals share a small
number of groups, the **teams**, as the shards of FoundationDB do
([Copysets](https://files.usenix.org/s3fs-public/cdn/atc13-cidon.pdf), Cidon
et al., USENIX ATC 2013).

- One journal is on one team: three members and up to two spares. Its nodes
  and its matchmakers have the same machines.
- The cell wants 5 teams for each machine, the default of FoundationDB
  (`DESIRED_TEAMS_PER_SERVER`). Two teams share at most one machine when the
  cell is large enough.
- FoundationDB builds 5 teams for each machine in total, so one machine is in
  about 15 of them. Here a machine is in about 5, as in the paper. A shard of
  FoundationDB survives the loss of two machines of its team. A Paxos journal
  does not, so it needs fewer teams.
- A new team starts from the machine that is in the fewest teams, then takes
  the pair that overlaps the least with the other teams. FoundationDB tries
  random teams and keeps the best one. This crate has no random value, so it
  looks at every pair.
- When the cell has its teams, a new journal takes the team with the least
  load. A team that lost a machine gets no new journal.
- No record names a team: the bookings show them. So the number of teams can
  change later.

A cell of five machines has ten groups of three, and the rule wants nine of
them. Copysets start to matter in a larger cell.

## Scenarios of the simulation

These are the names of the scenarios that the simulation must run. No code
exists for them on this branch.

| Scenario | What must hold |
|---|---|
| `cell_forms_while_machines_restart` | A cell forms once, also when a machine restarts at any step of `cell init` |
| `cell_restarts_as_a_whole` | Every task comes back from the manifests, before the control journal answers |
| `create_answer_is_lost` | A repeat under the same request id gives the same journal, never a second one |
| `two_clients_create_one_name` | One request gets the name, and the other one is refused |
| `controller_dies_after_its_write` | The next controller answers the journal that the old one created |
| `controller_is_slow_not_dead` | An old controller that comes back writes nothing more |
| `controllers_race_for_the_takeover` | One of them leads after the faults stop |
| `reference_of_a_dead_process` | A call never reaches a later process at the same address |
| `machine_reads_an_old_state` | It answers "not ready" or a state that was true, and stops no task |
| `machine_dies_before_its_manifest` | It formats the task again, and the task made no promise before |
| `machine_loses_its_disk` | It comes back under a new id, and each journal heals on its spares |
| `first_machine_loses_its_disk` | It never forms an empty copy of the control journal |
| `late_register_of_a_lost_machine` | A late first call of a lost id does not leave the cell without a stable state |
| `open_while_the_journal_heals` | The client reads and writes from the configuration that `open` gave |
| `client_knows_one_dead_machine` | The client reaches the cell through another machine |

## Limits

- No code elects a controller, and no code checks the health of a machine.
  The rules on the health come with #1898 (the cell controller), as pure
  rules in this crate and a loop in `parosd`.
- The placement does not know which machine is dead. A new journal can get a
  dead member, and its spares then heal it.
- A journal heals two times at most for its nodes and two times for its
  matchmakers. #1869 (a pool that refills) lifts it.
- The address of a machine never changes.
- A machine that joins and loses its disk before its first call lands can
  put its replacement out of service: the late call is the newest one at the
  address. The replacement runs what it has, and gets no new journal.
- One set of write limits holds for the whole cell, from its birth.
- The cell has no delete, no move, no tenant and no access token.
- The format of the bytes is version 0.

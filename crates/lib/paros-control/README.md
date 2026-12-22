# paros-control

The control level of parosd. A **cell** is a group of machines that serves
journals by name: a client creates the journal `orders`, opens it, and then
reads and writes it with no help from the cell.

The crate is pure: no clock, no I/O, no random value. It holds the commands
of a cell, the state that they build, the placement of a journal, and what
each machine must run. `paros-control-moonpool` holds the calls on
moonpool-rpc and the client. The program that runs a machine does not exist
yet.

## How a cell works

- **One control journal.** The state of the cell is the fold of one paros
  journal. Every machine reads it and holds the same state. The cell books
  this journal on its first machines.
- **One controller at a time.** The writer of the control journal is the
  controller. It answers `create` and `register`, and writes a renewal at a
  fixed interval. The renewal tells where it answers.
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
4. `src/cell/placement.rs`: which machines carry a new journal.
5. `src/cell/machine.rs`: the manifest, and `work`, what a machine runs.
6. `src/cell/description.rs`: the one function that builds a `JournalConfig`.
7. `tests/cell.rs`: one test for each rule.
8. The calls, the client and their example:
   `crates/lib/paros-control-moonpool/src/service.rs`,
   `crates/lib/paros-control-moonpool/src/client.rs`, then
   `crates/lib/paros-control-moonpool/examples/cell_sim.rs`.

`src/cell/plan.rs`, `src/cell/id.rs` and `src/cell/bytes.rs` hold small
types and the bytes. They can wait.

## Decisions to confirm

1. **Two crates.** `paros-control` stays pure, and `paros-control-moonpool`
   holds the calls and the client, as for `paros-journal`. The name of the
   control crate was open: this branch proposes `paros-control`.
2. **The record carries the placement.** The controller chooses the machines
   and writes them in the command. The state only checks them. A later
   version can place in another way, and old records keep their meaning.
3. **One counter gives every id.** Journals, nodes, matchmakers and
   controllers of journals share it, so an id is never used again in the
   whole cell.
4. **A new machine at a known address replaces the old one.** A machine that
   lost its disk comes back with a new id. The cell gives the old id no new
   journal. The old bookings stay, and the spares of each journal heal them.
5. **Two services and one fixed call.** Every machine serves `open` and
   `list`. Only the controller serves `create` and `register`. The fixed
   call `WhereIs` gives a reference to both. The reference of the controller
   dies when its machine stops being the controller, or restarts.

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

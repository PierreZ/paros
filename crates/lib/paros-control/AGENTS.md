# paros-control

The control level of parosd, one module for each level. Layer 3 of
`scripts/layers.sh`: pure, no runtime, no clock, no random value. It uses
paros-journal for `JournalConfig` and its types, never for a task.

- `src/cell/command.rs` → `Command` (`Register`, `CreateTenant`,
  `CreateNamespace`, `Create`, `Seat`), `Created`, `Done`, `Refusal`. A refusal is data: a record never panics a machine.
- `src/cell/state.rs` → `Cell`, a `StateMachine` of
  paros-replicated-state-machine. `Cell::formed(plan)` is the state before
  the first record. `Cell::create` and `Cell::join` give what the controller writes;
  the fold judges the record again. `Cell::missing` names the seats that the
  replacement of a lost machine must take, and `Cell::seat` gives the record.
  The fold finds a tenant and a journal by id in `src/cell/index.rs`: a record
  never looks at every journal, because a new controller folds them all.
- `src/cell/tenant.rs` → `Tenant`, `Owner`, `Namespace`, `JournalEntry`, `Birth`.
  The tenant of a person always has the namespace `default`. The plan makes the
  tenant `paros`, the pinned namespace of the cell and its two journals (no
  `Birth`), and a record makes each other entry. `restore` refuses a state that
  breaks one of these.
- `src/cell/placement.rs` → `Booking`, `Seats`, `Fault`, `place`. A booking
  is never withdrawn. It grows, always at the addresses of its birth:
  `check_birth` has the counts of a new one, `check` the ones that hold for ever. The ids of the tasks come from one counter
  of the cell, the ones of the tenants and journals from the caller, at random.
- `src/cell/shape.rs` → `Shape`, `IndexRole`, `IndexSeat`: the quorum system and the
  count of each role. A new role with an index is a variant of `IndexRole` with
  its tag, and the compiler shows the other places.
- `src/cell/team.rs` → `TEAMS_PER_MACHINE` and the choice of the team of a new
  journal. A team is read back from the bookings by address, never stored.
- `src/cell/machine.rs` → `Manifest`, `Task`, `Work`, `work`. `work` never
  leaves out a task of the manifest.
- `src/cell/reign.rs` → `Reign`, `Step`, `Answer`, `Rules`: the rules R1 to R4
  of the controller. The loop of `parosd` does each `Step` and decides nothing.
  Time comes in as a value.
- `src/cell/health.rs` → `View`, `Report`, `Health`: which machines answer.
- `src/cell/description.rs` → `Description`: `config` is the one place that
  builds a `JournalConfig`.
- `src/cell/plan.rs` → `Plan`, `CellIds`, `WriteLimits`. The plan holds the
  bookings of the control journal and of the journal of the election. `src/cell/id.rs` → the names
  and the ids. `src/cell/bytes.rs` → the bytes, version 3, by hand: a pure
  crate has no serde. A reader is total.
- `src/universe.rs` → `Map`, `Bucket`, `Reason`: which cell has a namespace. The hash of a
  bucket never changes.
- `src/universe/directory.rs` → `Directory`, the fold of the directory journal: the map, and
  the tenants with their namespaces. Its first record (`Origin`) makes the universe, and before
  it each question gets `Refusal::Unborn`. `src/universe/command.rs` → its records.
- `src/catalog.rs` → `Catalog`, the fold of a catalog journal: the journals of one namespace
  by name, never their machines.
- `src/creation.rs` → `Entry`, `State`, `Next`: the rules of a name that is `Creating`, then
  `Live`. The directory and the catalog share them. No program uses the two folds yet.
- `examples/cell.rs` → the one example, run by the `checks` job.
- `src/cell/tests.rs` → the rules that need more shapes than
  `Shape::CELL`.
- `tests/` → one test for each rule: `cell.rs`, `register.rs`, `health.rs`,
  `reign.rs`, `seats.rs`, `universe.rs`, `directory.rs`, `catalog.rs`. Each fails when its rule is taken out.

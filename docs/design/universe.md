# The universe

A **universe** is made of cells. A tenant has namespaces, and each **namespace** is in one cell.
paros runs one universe with one cell, and this page says how it is prepared for many: a second
cell must be an addition, not a change of a record, of a name or of a call.

The page is a design. Of what it describes, the code has the level of the cell only
(`docs/design/cell.md`). The steps that build the rest are in
[#1409](https://github.com/PierreZ/paros/issues/1409) (the order of the work).

It follows [Notes about cell-based
architecture](https://pierrezemb.fr/posts/notes-about-cell-based-architecture/), the post of
Pierre. "Who decided what", at the end, keeps his decisions apart from our choices.

## The rule

**A record belongs to the level that must keep it when a namespace moves to another cell.** The
booking of a journal (the machines that carry it) stays behind, so it belongs to the cell. The
names of the journals move, so they belong to the namespace. Which cell holds the namespace is
known by neither of the two, so it belongs to the universe.

## The levels

Each level has the same shape (goal 4 of `docs/design/goals.md`): a journal, a pure fold, and one
controller that writes. The state is always in a journal of a tenant: paros uses its own journals.

| Level | Journal | In the tenant | The fold holds |
|---|---|---|---|
| Cell (exists) | control journal | the cell tenant | machines, bookings, the namespaces that it holds |
| Universe | directory journal | the system tenant, `paros` | the cells, the map from a namespace to its cell, the tenants |
| Namespace | catalog journal | the namespace itself | the journals of the namespace |

There are two special tenants, because one of them cannot move:

- **The cell tenant.** Each cell has one, and it exists today. It has no name, so no client
  reaches it. It holds the control journal and the journal of the election. It never moves,
  because it is the cell.
- **The system tenant.** The universe has one, with the name `paros`. A person cannot create a
  tenant with that name. Its journals are booked, heal and later move as those of any tenant.

A controller asks the level below through a call, and gets back what that level recorded. It never
writes in the journal of another level.

**Who runs the controllers.** At first there is one election, the one of the cell, and its winner
runs the three. Then each level gets its own election, the universe first
([#2139](https://github.com/PierreZ/paros/issues/2139) (an election for each level)). So a
controller never reads the memory of another one, also when both are in one process, and each one
takes its own journal with `SetLeader` before it serves. The journal then refuses the writer
before it, whoever won which election.

## The names and the ids

A person names a journal `tenant/namespace/journal`, never its cell. A tenant is born with the
namespace `default`. A name of a journal is unique in its namespace.

A namespace has a name and no id. The tasks keep the names that they have today, made of the
tenant id and the journal id. That is enough, because a journal id is unique in its cell and not
only in its tenant (`new_journal_id` in `crates/lib/paros-control/src/cell/state.rs`). The name of
a task has no room for one more id: it takes up to 61 of the 64 bytes of the network.

A record that speaks of a namespace names it by the tenant id and the name of the namespace. Two
births of one name are two different catalog journals, so the id of the catalog journal tells them
apart.

## The records

**Of the directory journal:**

- The universe id, and the id of each cell.
- The **map**: a version, a table that gives the cell of each of 16384 buckets, and a table of
  overrides. A row of either is `Assigned` to a cell. A move will add `Moving`
  ([#1433](https://github.com/PierreZ/paros/issues/1433) (the move of a namespace)).
- Each tenant: its name, its id, the request that created it, and its namespaces.
- Each namespace of a tenant: its name, its **state** and its **incarnation**. Both are of the
  namespace and not of the tenant, because the namespace is the unit that moves, and a tenant can
  have namespaces in many cells.
  - The state is `Creating` or `Live` ("A creation" below). It says nothing of a move: the row of
    the map does, and a fact has one place.
  - The incarnation counts the moves of the namespace. It is 0 until a move exists.

**Of the control journal**, beside what it holds today: "this namespace is deployed here", with
the name and the id of the tenant, the name of the namespace, and the id and the booking of its
**first journal**. A cell creates a journal only for a namespace that it holds.

The first journal is how a machine finds the names of a namespace: it needs no name to find the
list of names. For the namespace of a tenant it is the catalog journal. The system tenant has one
namespace, `default`, and its first journal is the directory journal itself, which also holds the
names of the other journals of that namespace. So the directory has no catalog before it, and the
start below has no more steps than the levels.

**Of a catalog journal:** each journal of the namespace: its name, its id, the request that
created it, and `Creating` or `Live`.

## A creation

A creation writes at two levels, so the controller can die between the two records. Both creations
have one shape:

1. **The upper level writes the name, as `Creating`.** The record holds the id that the controller
   drew and the id of the request. For a tenant this is the directory, with `default` as
   `Creating`. For a journal this is the catalog.
2. **It asks the cell**, with these ids. The cell chooses the machines and writes one record:
   "deployed here" for a namespace, the booking for a journal. The same ids get the same answer.
3. **The upper level writes `Live`**, and the client gets its answer.

A repeat of the request finds its record and gets the same ids. When nobody repeats it, the
controller of the upper level goes on with each name that is `Creating`. So after the faults stop,
each name has its machines, and each booking has a name. A call on a name that is `Creating` gets
"not ready", and `list` does not show it.

The name comes first because a booking is never withdrawn
(`crates/lib/paros-control/src/cell/state.rs`): a booking with no name would stay for ever. When
the cell refuses the id of a journal, because it used it before, the namespace controller writes
another id in its record and asks again.

## The start

The directory says which cell, and **never which machines**. The bookings of all the journals,
those of the system tenant included, are in the control journal, and the place of the control
journal is in the manifest of each machine. So no step waits for a later one:

1. The machine reads its manifest and starts the tasks that it names. No journal is read.
2. It reads the control journal, from the place that the manifest gives.
3. It finds there the first journal of the system tenant, with its booking, and reads the
   directory.
4. It answers calls by name. For one, it reads the catalog of that namespace. It does not follow
   the catalogs of all the namespaces.

Before a step ended, a call that needs it gets "not ready". The journals that are open go on: a
write and a read of a journal need no controller, no directory and no catalog.

**The birth.** `parosctl init` forms the cell as today. The first controller then writes "deployed
here" for the system tenant, and the first directory: the universe id, this cell, each bucket on
this cell, and one override for `paros/default`. The next controller finishes what a dead one
began: it looks for the system tenant in the control journal, then for a first record in the
directory journal, and writes only what is not there.

## The lookup

The client library finds the cell of a namespace. There is no proxy on the path of a call.

1. The key is the bytes of `tenant/namespace`. A name holds no `/`, so two namespaces never have
   the same key.
2. An override for that key gives the cell. An entry names one key, and has a reason: dedicated,
   canary, quarantine, or the system tenant.
3. Else `bucket = CRC16(key) mod 16384`, and the table gives the cell of the bucket. The hash is
   CRC16-XMODEM, the one of Redis Cluster: `CRC16("123456789")` is `0x31c3`.

The hash never changes. A new cell changes rows of the table only. With one cell, every row names
it.

A client holds the map and not the list of the tenants, so what it holds does not grow with them.
Any machine gives the map. A machine that is asked for a namespace of another cell answers "not
here", with the version of the map that it knows. A client with an older map reads it again, and
asks again one time.

**"No such" is never said from an old state.** Decision 8 of `docs/design/cell.md` holds for each
journal: a machine says "no such tenant" from a read of the directory that began after the call,
and "no such journal" from such a read of the catalog. The position that a creation answers is in
the journal of the upper level, so a client keeps one for the directory and one for each catalog.
A machine that read a name as `Live` and not yet its booking says "not ready".

## With many cells

Parked, until Pierre asks: a second cell ([#2130](https://github.com/PierreZ/paros/issues/2130)
(how a cell joins a universe), [#1432](https://github.com/PierreZ/paros/issues/1432) (a second
cell joins)) and the move ([#1433](https://github.com/PierreZ/paros/issues/1433)). What the design
keeps ready for them:

- A cell that does not hold the system tenant keeps the last map that it read, with its version,
  in its own control journal. It serves the namespaces that it holds when the cell of the
  directory is down. It needs only the map: the names of its namespaces are in its own records. A
  name that it does not know then gets "not ready".
- No call goes from one cell to another on the path of a write or a read.
- The system tenant moves as any other. While it moves, no tenant is created and nothing else
  moves, and the clients go on with the map that they have.

## What it costs

- Each namespace has a catalog journal, with all the roles of a journal, also when nobody uses it.
  The cost of an idle one is not measured. [#2138](https://github.com/PierreZ/paros/issues/2138)
  (the namespace controller) measures 100 of them and writes the result here.
- The post of Pierre needs no write for a new tenant: its hash lands in a bucket that has a cell.
  paros writes a record, because a tenant has an id that is unique in the universe, and a wrong
  name must get "no such tenant". So a tenant is not created while the directory does not answer.
- The directory grows with the number of tenants and namespaces. It is in one journal, so it has
  the limits of one.

## Who decided what

**Pierre, 2026-12-24:**

- A universe is made of cells, and tenants are deployed in cells. "Follow the design to spread
  journals across cells", the design of his post.
- "For now, a target of a single cell and single universe is fine, but I want everything to be
  prepared for multi cell".
- "Store the tenant info a special tenants, always dogfooding". "Universe and tenants will need a
  controller storing data in a tenant".
- The namespace is the unit that is placed in a cell: "that's a good idea".
- One election first, then one for each level: "do a first iteration of A, then we will do
  gradually B".

**Decided before, in [#1432](https://github.com/PierreZ/paros/issues/1432):** the 16384 buckets by
CRC16, the table of overrides that is read first, one key for each override, and the key made of
the tenant and the namespace.

**Our choices, not said by Pierre:**

- Two special tenants, and the name `paros`.
- The form `tenant/namespace/journal`, and the namespace `default`.
- The catalog belongs to the namespace, not to the tenant, because a tenant can be in many cells.
  So the "tenant controller" of his words is one controller for each namespace.
- The state and the incarnation belong to the namespace.
- "Deployed here" names the first journal, and the directory journal is the first journal of the
  system tenant.
- A namespace has no id.
- The client library is the router, and CRC16-XMODEM is the variant of the hash.
- A creation writes the name first, as `Creating`. A client keeps one position for each journal
  that it creates in.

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
| Cell | control journal (exists) | the tenant of the cell, `paros-cell-<cell id>` | machines, bookings. New: the namespaces that it holds |
| Universe | directory journal | the tenant of the universe, `paros` | the cells, the map from a namespace to its cell, the tenants |
| Namespace | catalog journal | the namespace itself | the journals of the namespace |

A catalog journal has no name, and no call opens or lists it. `status` shows it as a part of its
namespace.

A controller asks the level below through a call, and gets back what that level recorded. It never
writes in the journal of another level.

**Who runs the controllers.** At first there is one election, the one of the cell, and its winner
runs the three. Then each level gets its own election, the universe first
([#2139](https://github.com/PierreZ/paros/issues/2139) (an election for each level)). So a
controller never reads the memory of another one, also when both are in one process, and each one
takes its own journal with `SetLeader` before it serves. The journal then refuses the writer
before it, whoever won which election.

## The tenants of Paros

The journals that Paros needs to work are in tenants that Paros creates for itself. **They are
ordinary tenants.** Each has a name, an id and a namespace `default` with a catalog, and each of
its journals but the catalog has a name, as in every tenant. The records, the calls that read
(`list`, `open`, `status`) and the spares that heal a journal are the ones of every tenant. The table
of the differences, below, is the whole list of the places where the code asks which tenant it is.

| Tenant | Its journals in `default` | How many |
|---|---|---|
| `paros-cell-<cell id>`, for example `paros-cell-276923e5c0d75ba0` | `control`, `election` | one for each cell |
| `paros` | `directory`, and later the `election` of the universe | one in the universe |

A cell takes the name of its tenant from its own random id, so it asks nobody when it forms. The
directory refuses a cell whose id it knows already.

There are two kinds, because a cell must start alone: its tenant stays with it, and the tenant of
the universe can move. The differences from the tenant of a person:

| Difference | Why | How |
|---|---|---|
| Nobody but Paros can use the name `paros`, or a name that begins with `paros-` | A name that a person has cannot be reserved later | The record of a tenant has its **owner**, Paros or a person. A call of a person always writes "a person", and the fold refuses that with a reserved name |
| A person cannot create or delete a journal or a namespace in these tenants, delete them, or write to their journals | A foreign record or a foreign writer in the control journal stops the cell | The owner never changes, so the controller refuses the call from the owner in "deployed here", before it writes anything. `open` answers with the owner, and the client library then gives a reader and no writer. The controllers and the candidates of an election take their writer from the description, with a call that is for machines only |
| `control`, `election` and their catalog have no record of their creation. The plan of `init` books them | No controller runs before the control journal exists | The folds of the control journal and of this catalog begin with what the plan says. From there on the entries are as any other |
| Each machine keeps the newest description of `control` and `election` on its disk, and a new machine gets them with the plan. Lost seats of these two are given first | A machine must find the control journal before it can read anything, and each other journal waits for these two | As today: "How a cell works" in `docs/design/cell.md` |
| The tenant `paros` is never `Creating` | The journal that would hold this record is the one that the birth makes | "The birth", below |
| An override of the map names the cell of each of their namespaces | The namespace of the tenant of a cell never moves, because it is the cell: a move refuses the reason "cell". For `paros/default`, the bucket of its name can then change its cell without it | One row of the overrides for each |

The refusal of a write stops a mistake, not an attack. The nodes of a journal do not know who calls
before [#1431](https://github.com/PierreZ/paros/issues/1431) (tokens) is built, and until then a
program that goes around the client library can write to any journal.

A journal of an election has many writers. That is a property of a journal and not of these
tenants, but `create` cannot ask for it yet.

One journal of Paros is not in a tenant of Paros: the catalog of a namespace is in that namespace,
because it must move with it.

Today a cell and its tenant have no name, the tenant has only an id, and `status` prints its journals as `(cell)/control` and
`(cell)/election`. [#2135](https://github.com/PierreZ/paros/issues/2135) (namespaces and reserved
names) makes it an entry of the state as any other, after
[#2125](https://github.com/PierreZ/paros/issues/2125) (ids on every call) gives the cell its id.

## The names and the ids

A person names a journal `tenant/namespace/journal`, never its cell. A tenant is born with the
namespace `default`. A name of a journal is unique in its namespace.

A namespace has no id of its own: **the id of its catalog journal is its identity.** Two births of
one name have two ids. A record or a call between two levels names a namespace by that id, so a
late call of an old controller never touches a newer namespace with the same name.

The tasks keep the names that they have today, made of the tenant id and the journal id. That is
enough in one cell, because a journal id is unique in its cell and not only in its tenant
(`new_journal_id` in `crates/lib/paros-control/src/cell/state.rs`). The name of a task has no room
for one more id: it takes up to 61 of the 64 bytes of the network. Two cells can have the same
journal id, and [#1433](https://github.com/PierreZ/paros/issues/1433) (the move of a namespace)
settles that for a move.

## The records

**Of the directory journal:**

- The universe id.
- Each cell: its id, its tenant, and the addresses of some of its machines. A
  client or another cell makes its first call there. The addresses are hints, not the place of a
  journal.
- The **map**: a version, a table that gives the cell of each of 16384 buckets, and a table of
  overrides. A row of either is `Assigned` to a cell. A move will add `Moving`. A row changes its
  cell with no move only when no namespace is in it.
- Each tenant: its name, its id, its owner, the request that created it, and its namespaces. The
  tenants of Paros are here too, so a list of the tenants shows them.
- Each namespace of a tenant: its name, the id of its catalog journal, its **state** and its
  **incarnation**. The last two are of the namespace and not of the tenant, because the namespace
  is the unit that moves, and a tenant can have namespaces in many cells.
  - The state is `Creating` or `Live` ("A creation" below). It says nothing of a move: the row of
    the map does, and a fact has one place.
  - The incarnation counts the moves of the namespace. It is 0 until a move exists.

**Of the control journal**, beside what it holds today:

- "This namespace is deployed here": the name, the id and the owner of the tenant, the name of the namespace,
  the request, and the booking of its catalog journal. So a machine finds the list of names of a
  namespace with no name.
- Each booking of a journal also holds its namespace and the request that asked for it. A cell
  books a journal only for a namespace that it holds.

**Of a catalog journal:** each journal of the namespace: its name, its id, the request that
created it, and `Creating` or `Live`.

## A creation

A creation writes at two levels, so the controller can die between the two records. Both creations
have one shape:

1. **It asks the cell if it can place a journal now.** When the cell cannot, nothing is written,
   and the answer is "not ready".
2. **The upper level writes the name, as `Creating`**, with the ids that the controller drew and
   the request. For a tenant this is the directory, with its namespace `default`. For a journal
   this is the catalog.
3. **It asks the cell**, with these ids. The cell chooses the machines and writes one record:
   "deployed here" for a namespace, the booking for a journal. It gives the same answer to a
   repeat, which has the same journal id, namespace and request. For anything else with that
   journal id, it says that the id is used.
4. **The upper level writes `Live`**, and the client gets its answer.

A repeat of the request finds its record and gets the same ids. When nobody repeats it, the
controller of the upper level goes on with each name that is `Creating`, until the cell places it.
So after the faults stop, each name has its machines, and each booking has a name.

For the other calls: an `open` of a name that is `Creating` gets "not ready". Another request for
a name that exists gets "name taken", and `list` shows a name that is `Creating` as such, so
nobody meets a taken name that they cannot see.

When the cell says that the id of a journal is used, the controller of the upper level writes
another id in its record and asks again. The client gets an id only at `Live`, so it never sees
two.

The fold of the upper level judges each of these records where it lands, as the fold of the cell
does. A second `Creating` of the same request changes nothing, and the controller goes on with the
ids that the state holds, not with the ones that it drew. The record that changes an id names the
id that it replaces, and the record `Live` names the id that the cell placed. The fold refuses
either one when the name is not `Creating` with that id. So two tasks that finish one creation
never leave a booking with no name.

The name comes first because a booking is never withdrawn
(`crates/lib/paros-control/src/cell/state.rs`): a booking with no name would stay for ever.

**A delete** ([#1426](https://github.com/PierreZ/paros/issues/1426)) goes the same way: the upper
level writes `Deleting`, with the request and the id, the cell records that the id is gone, and
the upper level removes the name. It keeps the request with the id that is gone, so a repeat gets
the same answer and never deletes a newer journal with the same name. A name that is `Deleting`
never gets another id and never becomes `Live`. The cell records that an id is gone also when it
never booked it, so a late call of an old controller books nothing.

Before a namespace goes, its catalog takes a record that closes it, and its fold then refuses each
creation: only the catalog can judge that the namespace is empty. #1426 decides what a delete does
with a namespace that has journals.

## The start

The directory says which cell, and **never which machines carry a journal**. The bookings of all
the journals, those of the tenants of Paros included, are in the control journal, and the place of
the control journal is in the manifest of each machine. So no step waits for a later one:

1. The machine reads its manifest and starts the tasks that it names. No journal is read. A
   machine with an empty disk first asks another one for the plan, as today.
2. It reads the control journal, from the place that the manifest gives. It now knows the
   namespaces of the cell. For a call on one of them, it reads the catalog of that namespace. It
   does not follow all the catalogs.
3. It finds the directory as any journal with a name: the control journal says that
   `paros/default` is deployed here, the catalog of that namespace gives the id of `directory`,
   and the control journal gives its machines. It reads the directory. The catalog of
   `paros/default` is not needed again while the machine runs.

**What needs the directory:** to create a tenant, to list the tenants, and to say "no such
tenant" or "no such namespace". A name that is not deployed here gets "not ready" while the directory does not answer.
`open`, `list` and `create` in a namespace that is deployed here need the control journal and the
catalog only. So the loss of the directory journal stops no namespace. A journal that is open
needs none of the three for a write or a read.

**The birth.** `parosctl init` forms the cell. Its plan books two journals today, `control` and
`election`, and will book three: the catalog of their namespace too. The first cell of a universe
also makes the universe. The controller does this, in this order:

1. In the control journal, one record: `paros/default` is deployed here, with the id of the tenant
   and the booking of its catalog. The controller draws the ids.
2. It creates the journal `directory` in `paros/default`, as "A creation" says.
3. In the directory journal, **one record**: the universe id and the cell of the plan (#2125), the
   two tenants of Paros with their ids and their namespaces as `Live`, one row that gives all the
   buckets to this cell, and one override for each of the two namespaces.

The next winner of the election of the cell finishes what a dead one began: it looks for each of
the three in its journal, and does only what is not there. The fold of the directory refuses a
second record of this kind, and refuses every other record before the first one. A machine that
reads a directory with no record says "not ready", never "no such tenant".

## The lookup

The client library finds the cell of a namespace. There is no proxy on the path of a call.

1. The key is the bytes of `tenant/namespace`. A name holds no `/`, so two namespaces never have
   the same key.
2. An override for that key gives the cell. An entry names one key, and has a reason: dedicated,
   canary, quarantine, a tenant of a cell, or the tenant of the universe.
3. Else `bucket = CRC16(key) mod 16384`, and the table gives the cell of the bucket. The hash is
   CRC16-XMODEM, the one of Redis Cluster: `CRC16("123456789")` is `0x31c3`.

The hash never changes. A new cell changes rows of the table only. With one cell, every row names
it.

A client holds the map, with the addresses of each cell, and not the list of the tenants. So what
it holds does not grow with them. Any machine gives the map. A machine that is asked for a
namespace of another cell answers "not here", with the version of the map that it knows:

- The client has an older map: it reads the map again, and asks again one time.
- The client has a newer map: it takes the answer as "not ready", and asks another machine.

**"No such" is never said from an old state.** Decision 8 of `docs/design/cell.md` holds for each
journal, with reads that began after the call. A machine says "no such tenant" from such a read of
the directory. It says "no such journal", or gives a list, from such a read of the control
journal, which says which catalog the namespace has now, and then of that catalog.

The answer of a creation gives the position of the `Live` record. A client keeps one position for
the directory and one for each catalog, by the id of the catalog journal, which each answer gives.
When the client holds a position under another catalog id than the one that the machine knows for
the namespace, the machine reads the control journal again before it answers. A machine that read
a name as `Live` and not yet its booking says "not ready".

## With many cells

Parked, until Pierre asks: a second cell ([#2130](https://github.com/PierreZ/paros/issues/2130)
(how a cell joins a universe), [#1432](https://github.com/PierreZ/paros/issues/1432) (a second
cell joins)) and the move ([#1433](https://github.com/PierreZ/paros/issues/1433)). What the design
keeps ready for them:

- A cell that does not hold `paros/default` keeps the last map that it read, with its version,
  in its own control journal. It needs only the map, because the names of its namespaces are in
  its own records.
- No call goes from one cell to another on the path of a write or a read.
- A cell that joins brings its own tenant, with the name of its own id. One record of the
  directory adds the cell, the tenant and its override.
- The namespace `paros/default` moves as any other. While it moves, no tenant is created and nothing else
  moves, and the clients go on with the map that they have.

## What it costs

- Each namespace has a catalog journal, with all the roles of a journal, also when nobody uses it.
  The two namespaces of Paros have one too. The cost of an idle one is not measured. [#2138](https://github.com/PierreZ/paros/issues/2138)
  (the namespace controller) measures 100 of them and writes the result here.
- The post of Pierre needs no write for a new tenant: its hash lands in a bucket that has a cell.
  paros writes a record, because a tenant has an id that is unique in the universe, and a wrong
  name must get "no such tenant". So a tenant is not created while the directory does not answer.
- After each election the winner takes and reads every catalog, to find the names that are
  `Creating`. It does this in the background, a few at a time, and takes a catalog at once when a
  call needs it. So a new controller costs one `SetLeader` and one read for each namespace. #2138
  measures that too.
- The directory grows with the number of tenants and namespaces. It is in one journal, so it has
  the limits of one.

## Who decided what

**Pierre, 2026-12-24 and 2026-12-25:**

- A universe is made of cells, and tenants are deployed in cells. "Follow the design to spread
  journals across cells", the design of his post.
- "For now, a target of a single cell and single universe is fine, but I want everything to be
  prepared for multi cell".
- "Store the tenant info a special tenants, always dogfooding". "Universe and tenants will need a
  controller storing data in a tenant".
- "Namespace? Is it the unit that is placed in a cell? If so, that's a good idea".
- About the tenants that hold the journals of Paros (2026-12-25): "What I want is that tenants holding this are simple
  tenants created by Paros to handle himself".
- One election first, then one for each level: "do a first iteration of A, then we will do
  gradually B".

**Decided before, in [#1432](https://github.com/PierreZ/paros/issues/1432):** the 16384 buckets by
CRC16, the table of overrides that is read first, one key for each override, and the key made of
the tenant and the namespace.

**Our choices, not said by Pierre:**

- The rule that gives a record to a level.
- One tenant for each cell and one for the universe, the names `paros` and `paros-cell-<cell id>`,
  that every name that begins with `paros-` is reserved, the owner in the record of a tenant, and
  the differences of the table.
- The three steps of the birth, and that the plan books the catalog of the tenant of the cell.
- A person can list and read the journals of these tenants, and not write to them.
- The form `tenant/namespace/journal`, and the namespace `default`.
- The catalog belongs to the namespace, not to the tenant, because a tenant can be in many cells.
  So the "tenant controller" of his words is one controller for each namespace.
- The state and the incarnation belong to the namespace, and its identity is the id of its catalog
  journal.
- The tenants of Paros have a catalog too, so that no reader of a name has a second way.
- The election of the universe comes before those of the namespaces.
- The client library is the router, CRC16-XMODEM is the variant of the hash, "not here" has one
  repeat, and the tenants of Paros are a reason for an override.
- A namespace works while the directory is down, and another cell keeps the map only.
- The shape of a creation and of a delete: the name first, as `Creating`, and a controller that
  finishes it. A client keeps one position for each journal that it creates in.

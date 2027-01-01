# The cell

A **cell** is a group of machines that serves journals by name: a client creates
the journal `orders` of the tenant `acme`, opens it, and then reads and writes
it with no help from the cell. This page is the design of the whole cell.
[`universe.md`](universe.md) is the design of the levels around it. When they
are built, the tenants move from the control journal to the directory of the
universe, and the names of the journals to the catalog of their namespace. The
machines and the bookings stay here. `nix run .#compose` runs a cell of five
containers on one host (`docs/demo.md`). The order in which to read the code is
in `crates/lib/paros-control/README.md`.

## The crates

The crates of a cell have the shape of those of FoundationDB:

| Crate | What it holds | In FoundationDB |
|---|---|---|
| `paros-control` | the rules of a cell, pure | the rules of data distribution |
| `paros-protocol` | the calls of a cell and their messages | the interfaces in `fdbclient` |
| `paros-client` | the client: tenants, create, list, open, the writer of a journal | `fdbclient` |
| `parosd` | the machine | `fdbserver` |
| `parosctl` | the commands and what they print | `fdbcli` |
| `paros-bench` | the load generator | `mako` |

The rules are a crate of their own because the controller, the machine, the
client and the simulation all use them, and none of them needs the network to
test them.

## How a cell works

- **One control journal.** The state of the cell is the fold of one paros
  journal. Every machine reads it and holds the same state. The plan of the
  cell books this journal, and the journal of the election, on the first
  machines.
- **One controller at a time.** The writer of the control journal is the
  controller. It answers `create_tenant`, `create_namespace`, `create`, `register` and `health`.
  Every machine that has the plan is a candidate of the election ("The election"
  below). The
  machine that has the turn takes the control journal, reads it to its end, and
  only then serves (the rules are in `cell/reign.rs` of `paros-control`). When
  its lease runs out, it changes nothing more. It goes on when the election
  gives it the same term again, and stops when another machine has the turn.
  The fence of the control journal keeps the cell safe also when it does not.
- **The control journal stays short.** The controller writes a checkpoint of the
  state when 256 records follow the last one (`Settings::checkpoint_every`),
  then truncates the journal to it. A machine that starts reads from the last
  checkpoint. While the journal takes no truncate, it grows, and the controller
  tries again after a pause (`Settings::truncate_again`).
- **Tenants and namespaces.** Each journal belongs to one namespace of one tenant,
  and its name is unique in that namespace. A tenant is born with the namespace
  `default`, and `create_namespace` adds more. A person names a journal
  `tenant/namespace/journal`. `parosctl namespace create` makes a namespace.
  A tenant and a journal have a name, a string, and an id, a `u64`. A namespace has
  a name only. The two journals of the cell are `control` and `election` of
  the namespace `paros/cell-<cell id>` ("The tenant of Paros" in
  [`universe.md`](universe.md)). They are entries of the state as any other. The plan
  makes them, and not a record.
- **The tenant `paros` belongs to Paros.** The state says it: a tenant has an owner,
  and a namespace says if it is pinned to its cell. A person gets no tenant with the
  name `paros` or with a name that starts with `paros-`, and the controller refuses to
  create something for a person in the tenant `paros`. Everyone reads this tenant by
  name, as any other: the answers carry the owner and the pin. The client library
  gives a person no writer on a journal of Paros.
- **`cell init` forms it.** The operator runs it one time and names every
  machine. It draws one plan and gives it to each of them. The plan names the
  first machines by their random ids, and only `cell init` makes a machine
  format its part of the control journal.
- **Every call names its cell.** The plan holds two random ids that `cell init`
  draws: the id of the cell and the id of its universe. Each call of the catalog,
  of the controller and of the register of the election carries the id of the cell, and a machine that has a plan
  refuses a call that carries another id or none (`OtherCell`). So an address of
  another cell in a list never gives a wrong answer, and never registers a
  machine in the wrong cell. Three calls carry no id. `WhereIs` answers with the
  id, and a client that has none learns it there. `Formation` gives the plan to a
  machine that has none. `Map` gives the map that says which cell has a namespace
  (`docs/design/universe.md`). A client keeps the first id that it learned, so when
  its list mixes two cells and it names no id, the first machine that answers
  chooses the cell.
- **A machine can name its cell.** `parosd --cell-id` starts a machine for one
  cell. It stops when its disk holds the plan of another cell, or when every
  machine that it asks is in one. While one of them is silent, it warns and asks
  again. A blank machine refuses the plan of another cell
  that `cell init` offers and goes on waiting: a wrong command must not end a
  good machine. `cell init` asks each machine what it waits for before it gives
  any plan. Without the flag, a blank machine takes the first plan that it gets.
- **No order to a machine.** A machine reads the control journal again and
  again, compares the state with its own manifest and starts what the state
  books on it. A read that fails changes nothing: the machine keeps the state
  that it has. It stops a task that has an index, or a controller of a journal, when a
  record gave its place to another machine. It deletes the store of a replica only when
  the new one holds as much ("The replica of a silent machine").
- **A machine starts from its own disk.** Its manifest names the tasks that
  it runs, with their configurations. A cell that restarts as a whole comes
  back with no controller.
- **A machine keeps the newest description of its journals.** When the control
  journal shows that a booking grew, the machine writes the description of that
  journal on its disk (`Entry::Seats`), for each journal that it carries and for
  the two journals of the cell. It starts from these, not from the plan. A new
  machine gets those of the two journals of the cell with the plan. So a cell
  that replaced each of its first machines can still restart.
- **A configuration does not grow with each loss.** It names the first members,
  and each other task on a machine that is in service whose seat no other machine
  took. So the frame of the
  network, which is fixed at the start of a machine, has room for each journal
  for its whole life (`Shape::most_nodes`). A node that starts with a newer
  configuration than its store takes the new nodes in its pool.
- **A store is formatted once.** The machine formats the store, writes that in
  its manifest, and then runs the task. The manifest is whole or lost, never
  older. A machine that lost it is a new machine: it deletes its stores and
  draws a new id. A disk that fails to answer is no loss: the machine stops and
  reads it again.
- **A machine that lost its disk says so.** It gets the plan from another
  machine, reads the control journal itself, finds its old id at its own
  address, and answers that the nodes of that id are lost. The journals
  replace them with no controller.
- **It runs at once what needs no seat.** The proxy leaders, the batchers and
  the unbatchers of the old id keep nothing on disk, and their journals call them
  at this address. So the new machine runs them as soon as it has the plan, with
  no controller, and writes nothing in its manifest. When the seat comes, it
  writes the task in its manifest, and runs it again with the new generation of its
  place. Without this
  rule a journal of the cell misses one unbatcher in three until a controller
  gives the seat, and the slots that this one owes get no answer. On slow disks
  the journal of the election then loses each controller before it gives a seat
  (#2149 (a cell with no controller on slow disks)). A node, a matchmaker and a controller of a journal wait for the
  seat, which gives them a new id: a store that is empty never answers for a
  lost one. A replica keeps its index but it answers for a store, so it waits for the
  seat too. Until then one slot in three of that journal gets no answer, and the
  client asks again (L39 of `docs/design/known-limits.md`).
- **It then registers its new id.** Before the controller writes that, it asks
  the address of the machine for its id. So the late first call of an id that
  lost its disk replaces nobody. A machine that reads that its own id was
  replaced stops for good: its old disk came back.
- **A booking carries its shape.** The shape is the quorum system of the
  journal and the count of each role. Every new journal has the shape
  `Shape::CELL`: four nodes on an acceptor grid of two rows and two columns,
  three matchmakers, up to two spares of each, and three replicas, controllers, proxy
  leaders, batchers and unbatchers. A later
  default never changes a journal that exists.
- **A journal heals itself.** Each journal has its own controllers and up to
  two spare nodes and two spare matchmakers. They move the journal off a lost
  machine, and the cell controller does not take part.
- **A new machine takes the seats of the one that it replaced.** The cell
  controller writes one record (`Command::Seat`) for each journal that had a task
  on the lost machine, the control journal first. The new machine reads the
  record and starts a node, a matchmaker and a controller with new ids, and the
  tasks with an index. The node and the matchmaker are spares. So a journal has
  its spares again, and it can lose any number of machines, one after the
  other. While requests wait, the controller gives one seat between two of them.
- **Each task leaves a silent machine.** A batcher, an unbatcher, a proxy
  leader and a controller of a journal keep nothing on disk, so another machine can
  run them at once. A replica leaves it too, and copies its log on the new machine. A
  node and a matchmaker vote, so another machine gets a new spare in their place. The
  next three sections give the rules.

## The tasks of a silent machine

A machine can be gone for good, with no new machine at its address. Then the cell
gives its tasks to other machines
(`crates/lib/paros-control/src/cell/replace.rs`, #2286 (replace dead roles)).

- **Two witnesses.** The failure detector says that the machine of a task is dead: to a
  controller of the journal, for a batcher, an unbatcher, a proxy leader, a replica, a node
  or a matchmaker, and the machine that runs this controller says so in a report that came after the machine was silent. The cell controller must find the machine silent too. So a cut
  between two machines moves none of them, and a slow machine is not silent. Nobody asks a controller of a journal
  from its journal, so the cell controller alone judges it. A machine that is cut
  from the cell controller alone loses its controllers of journals. That costs one record,
  and two controllers of a journal at once are safe.
- **One record** (`Command::Replace`) for the tasks that can move at that time, as many as one
  write of the control journal carries. The next record takes the rest. It has one
  move for each journal and each silent machine, the control journal first, and names in
  each move the machine that loses the tasks. Each write of the control journal waits for
  the disks of its nodes, so one record holds several moves. The state takes every move of the record or none, and refuses it when
  another record moved one of the tasks before. The write needs a write quorum of the control
  journal, as each record of the cell, and no answer of the old or of the new machine.
- **A place keeps its index, a controller gets a new id.** The generation of a place
  counts the machines that had it, and the highest one wins (D21 of
  `docs/design/paper-departures.md`).
- **The new machine** answers and has no task of the same role in the journal. A
  machine that carries the journal goes first, then the one with the fewest tasks.
  With no such machine, the task waits. One function chooses (`Free::take`).
- **Each machine that reads the record** tells its tasks and its handles the new
  place, while they run. The old machine stops its task when it reads the record. Until
  then two tasks run at one index, which is safe (D21). A replica stops in two steps: the
  next section.
- **A client learns it from an `open` that waits.** The request says which description
  the client has (`OpenRequest::known`). The machine answers when it has a newer one,
  or after some seconds. The client keeps its handle, and the calls that wait go on.
- **All the machines of a cell run one version of parosd.** The packets carry no
  version, and an older machine does not know the record.

## The replica of a silent machine

A replica holds the log, so it moves with two rules more (D15 of
`docs/design/paper-departures.md`). It waits until its machine is dead for 60 seconds
(`Tunables::replica_silence`), where a helper moves at once: the new one copies the
whole log, and a machine that restarts comes back before that.

1. **The former replica stops its answers at once.** When its machine reads that the
   place moved, the task answers no beat, no client and no controller, and it learns
   nothing more. So the leader counts the new one alone. The new one starts empty and
   learns from the nodes and from the other replicas.
2. **It deletes its store only when the new one holds as much.** It says to the new one
   how much of the log it holds (`Packet::FormerHolds`), again and again. The new one can
   miss a slot that no other store has: it pulls it from the former one. When the new one
   holds as much on its disk, it says so (`Packet::ReplicaHolds`). The machine then
   deletes the store, and after that writes in its manifest that it left the task
   (`Entry::Left`). Each of the two is a write of one machine, and needs no quorum.

So when all three machines of the replicas go away, one after the other, and come back,
no record is lost with a store that a machine deleted. A machine that comes back without
the store of a former replica says that it is lost, and has nothing to give.
`parosctl journal status` shows how much of the log each replica holds.

## The spares of a silent machine

A node and a matchmaker vote, so nobody takes their place: the journal itself moves its
votes from the lost machine to its spares, after a short window. That uses a spare. So
the cell gives the journal a new one on another machine, and the journal can lose any number of
machines, one after the other, while enough of them are left.

- **A new id, on another machine.** The record holds a new node and a new matchmaker with
  ids that nobody had. They are spares: they hold no vote, and the controllers of the journal choose
  when to use them. A journal then has as many copies that run as at its birth.
- **The two witnesses, after 60 seconds.** It is the window of a replica: a machine that
  restarts comes back before that.
- **One witness when another machine has the address.** That machine answers, so no
  controller of a journal finds a dead address. A machine that registers takes the seats of
  the old one at once (decision 4). When it did not register for 60 seconds, also
  when its process starts again and again, the
  controller of the cell alone moves every task of the old machine. No cut looks
  like this: a process answered, and gave another id.
- **A matchmaker or a node that lost its store says so**, as long as its machine
  runs (`run_lost` of `paros-journal`). Its journal then replaces it at once.
- **The old seat is left first** (`Seats::left`), and the cell withdraws the node later (the
  next section). The old node can still be a member in force, or hold a vote that a later election
  needs. So a machine that comes back goes on with it until then. The machine takes no second
  node of that journal while it has this one. The old matchmaker goes in the same way ("A
  matchmaker that works leaves").
- **The controllers of the journal learn it from the record too**
  (`JournalConfig::add_task`). A new node also announces itself, but its machine can die
  before that. A controller that never heard of the node would never call it silent, and the
  journal would stay one spare short.
- **No machine is free** when each one that answers has a node of the journal. Then the
  seat waits. A cell of five machines has one spare node for each journal, and after one loss none.

The judges are "whole again" and "seats" of parosd-sim, red with the control
`Break::GivesNoSpare`, and the test of a cell of eight machines that loses four.

## An acceptor that works leaves

An acceptor whose seat another machine has is one too many, also when its machine came back and
works. Its journal gives it up, and then the cell takes it out. Matchmaker Paxos says when that
is safe: when the garbage collection passed each configuration that names the node, no leader
needs its votes, and the machine may stop (§3.5 of the paper).

1. **The journal replaces it.** `Seats::left` tells the controllers of the journal which nodes must
   leave (`JournalConfig::leave_node`). A controller moves the journal to a configuration
   with a spare in the place of such a member, although the member works (rule 15 of
   `docs/design/journal-controller.md`). Every member must answer then, and each repair goes
   first. With no spare, the member stays.
2. **The node retires.** The leader makes the floor of the garbage collection effective, every
   matchmaker in force agrees and refuses each later configuration that names the node (rule 6).
   The machine says so in its health report (`TaskHealth::Retired`).
3. **The cell withdraws it** in one record (`Command::Withdraw`), once the report came. The
   write needs a write quorum of the control journal, as each record of the cell. The state
   refuses it only when the node still has its seat, or runs on another machine than the record
   says: the state cannot see a retirement,
   so the controller waits for the report.
4. **The machine deletes the store.** It stops the node, waits until the task ended, deletes the
   store, and then writes in its manifest that the node left (`Entry::Left`). Each of the two
   is a write of one machine, and needs no quorum. After a crash between the two, the machine
   does it again. It can now take a new node of the journal.

An id is never given again. A first member that is withdrawn keeps its line in the
booking (`Seats::withdrawn`), because the first configuration of the journal names it for ever.
A node whose store is lost never retires, so it stays in the booking, also when its machine works.

The judge "taken out" of parosd-sim is red when a configuration in force names a node that
the cell took out, then or later (the control is `Break::TakesOutTooEarly`). In journal-sim the
walk asks a member that works to leave: "settle" wants it out and stopped at the end
(`Break::DeafToLeaves`), and the check of the offers wants every other member to answer when it
goes (`Break::HearsTheSilent`).

## A matchmaker that works leaves

A matchmaker whose seat another machine has goes in the same four steps as an acceptor. Matchmaker
Paxos says when its store has no use: a handover stops the old set and gives the new set the state
of the old one whole, and the old matchmakers then shut down (§5 of the paper).

1. **The journal replaces it.** `Seats::left` tells the controllers of the journal which
   matchmakers must leave (`JournalConfig::leave_matchmaker`). A controller hands the set in force
   over to the set with a spare in the place of such a member (item M4 of
   `docs/design/journal-controller.md`). The set must be whole (every member serves it), the
   journal steady, and no node may wait for its retirement check, because such a check needs every
   member of the set in force. A matchmaker that leaves is never a spare again.
2. **The matchmaker ends.** Once it serves neither the set in force nor a later set, and every
   member of the set in force serves that set, a controller releases it (item M5). Each member of the
   set in force then holds its bootstrap, so no handover needs an older set again. A member of an
   older set that missed its stop still serves that set, but no quorum of it is left, so it goes
   too. The task ends, and the machine says so in its health report (`TaskHealth::Retired`). A
   machine that restarts runs it again, and a controller releases it again.
3. **The cell withdraws it** in the same record as a node (`Command::Withdraw`, which names the
   role).
4. **The machine deletes the store**, as for a node.

A first matchmaker that is withdrawn keeps its line in the booking, because the first set of the
journal names its address for ever. A matchmaker whose store is lost stays in the booking.

The test `a_machine_that_comes_back_deletes_the_stores_of_its_old_nodes_and_matchmakers` of parosd
brings a machine back after the cell gave its seats away, and waits until the disk holds no store
of an old node or matchmaker.

## The balance of a cell

A new machine is empty, and a machine that was silent and comes back has none of its
helpers: the batchers, the unbatchers, the proxy leaders and the controllers of journals, which keep
nothing on disk. The cell controller gives it helpers of the machines that carry more. The
rules are pure (`crates/lib/paros-control/src/cell/balance.rs`), and `Cell::balance` builds
the record. The tasks with a store do not move yet: #2449 (a pure balancer for the stores) has
their rules, and #2453 (the controller carries a journal to its target) uses them.

- **A policy behind a trait.** `Balancer::next` gets a `Snapshot`, which is only numbers and
  the time, and gives one move or nothing. So a test describes a cell of 1 PB with no
  data, and one harness judges every balancer. The papers leave the policy open.
- **`EvenHelpers` is the first one.** The machine with the most helpers gives one to the
  machine with the fewest, when the gap is 2 or more. With a gap of 1 the two would swap for
  ever. When the first machine has nothing that can move, the next one gives.
- **Any machine that answers for 60 seconds** without a break (`Tunables::replica_silence`)
  can take a helper, also one that does not carry the journal. No machine gets two tasks
  of one role of a journal.
- **A journal that heals keeps its places.** Its helpers still count. A journal is whole when
  each of its helpers and replicas runs at its place, and each of its controllers says that it has
  nothing to do.
- **A heal goes first.** The controller looks for a move to balance only when no task of a
  silent machine can move, and no replaced node or matchmaker waits for its withdrawal.
- **Its own record**, `Command::Balance`, with several moves, because each write of the control
  journal waits for the disks of its nodes. It holds what one write carries, and the next record
  takes the rest. It moves at most one task of each role of a journal,
  so the other two go on. The fold takes all the moves or none, and refuses a task that is not
  on the machine that gives it, or that keeps something on disk. A controller of a journal gets a new
  id, because the old one can still run when the new one starts.
- **The next record waits for a state**: each helper that has its place on a machine that
  answers runs there. A new controller of the cell sees the same state, so it needs no memory of
  the moves.
- **The machines do as after a heal.** The one that gives stops the task when it reads the
  record, and the one that takes starts it. The record can reach them in any order, so for a
  short time a journal has two or four tasks of the role.
- **The 60 seconds are a fact of the machine, not a wait of the controller.** Each report says how
  long the process has run with its id. A new controller counts from the start of that process,
  so it waits only for its first report of each machine. A break that this controller sees
  starts the count again. A break from before its first ask, or from before a pause of its asks,
  is forgotten: a helper keeps nothing, and a machine that goes silent again loses it by a heal.
  A controller whose own process is younger than 60 seconds counts only the age of that process.
- **The balance says what it does.** `Cell::balance` gives a `Balance`: a record (`Moves`), a
  helper of the last record that does not run yet (`OnItsWay`), a move that waits (`Waits`), or
  nothing left (`Even`). A move waits when the balancer gives it on `Snapshot::settled`, the same
  cell with each machine that answers steady and each journal whole, and not on the real one.
  The controller that reigns puts this in the part `cell balancer` of the `Health` of its
  machine while it is in office, and the report of the machine carries it (#2460). Only `Even`
  is settled, and a controller whose balance is off (the planted break `never-balances`) says
  `Even` too.

The nodes, the matchmakers and the replicas have a store. `EvenStores` evens them out, spares
included, by the count of stores on each machine:

- **A whole journal goes to another team**, as a shard of FoundationDB goes from one server
  team to another. The machines of both teams keep their tasks. A task with a store never moves
  alone: each journal would then have a team of its own, and the cell too many copysets.
- **One journal moves at a time**, because a replica copies its whole log.
- **The targets are the teams that exist, and the one that the cell builds for a new journal
  now.** The rules of "Copysets" give both. With a rule of its own, the balancer and the
  placement would undo each other for ever.
- **A journal that is not at home goes first**: its team has too many or too few spares, or other
  spares than a team with the same members, or a heal put one of its stores on a machine
  outside its team. So a journal gets the spares that its cell
  could not give at its birth, and the journals that the heals scattered share one team again.
- **Then the heaviest team gives a journal to the lightest one.** Each machine that gives and the
  one that takes end closer to each other than before: 6 and 1 stores can become 3 and 4.
- **A journal that heals does not move**, and a team is a target only when each of its machines
  answers for 60 seconds.

The stores of a journal move together, so the counts can end more than 1 apart. In the
test of a cell of 1 PB with 10 new machines, each machine ends within 10 % of the mean. The two
journals of a cell of five, with two new machines, end at 4, 4, 6, 3, 3, 4 and 4
stores. A journal seldom moves two times: a team that it went to can become a heavy one.

## Decisions

1. **The rules are pure.** The calls, the client and the machine are in the
   crates above `paros-control`.
2. **The record carries the placement.** The controller chooses the machines
   and writes them in the command. The state only checks them. A later
   version can place in another way, and old records keep their meaning.
3. **The ids of tenants and journals are random.** The controller draws them,
   and the state refuses one that is zero or used in the cell. The ids of the
   tasks of a journal come from one counter of the cell. An id is an address:
   it gives no right.
4. **A new machine at a known address replaces the old one.** A machine that
   lost its disk comes back with a new id. The cell gives the old id no new
   journal. The old bookings stay, and the new machine takes the seats of the
   old one: a new spare node, a new spare matchmaker and a new controller, with
   new ids. When no new machine comes, another machine takes the seats ("The spares of a
   silent machine").
   The record names the machine that it replaces, and the state refuses it
   when another one is there by then.
5. **Journals share copysets.** See the next section.
6. **Two services and one fixed call.** Every machine serves `open`, `list`,
   `list_namespaces`, `list_tenants`, `plan`, `report` and `machines`. Only the
   controller serves `create_tenant`, `create_namespace`, `create`, `register` and
   `health`. The fixed call `WhereIs` gives a
   reference to both. The reference of the controller dies when its machine
   stops being the controller, or restarts.
7. **The plan holds the place of the two journals of the cell.** The machines
   keep the plan, not a rule that computes the place again. So a new version
   of the placement never moves the control journal.
8. **A client reads what it created.** The answer of a creation carries the
   position of its record. The client sends the highest one with each later
   call that reads the cell, and a machine that did not read it says "not ready".
   A new client has no position. So a machine never says "no such journal", "no
   such tenant" or gives a list from an old state: it answers from a
   read of the control journal that began after the call. A slow read holds the call, and the
   client asks another machine meanwhile. A read that fails gives "not ready".
9. **A new journal goes to machines that answer.** The controller asks every
   machine in service for its report, at most once a second. An ask has no clock. A
   machine is silent when the failure detector of the transport says that nobody
   answers at its address: 4 s after a crash, and up to 14 s after a cut. An address
   that gives another id makes the old machine silent at once. A controller that has the
   turn again after a pause moves nothing before it finds the machine silent again. A machine that is only
   slow is not silent: it gives its report beside the loop that waits for its disk
   (`crates/bin/parosd/src/shown.rs`). A new controller knows nothing: it creates no journal before it
   asked every machine. `health` gives what it knows, for a person to see. A journal moves its
   own votes to its spares with no help of it. The seats of a silent machine go to
   other machines because of it. Only machines that answer are members. A machine that does not answer is a
   spare when no other one is left. With fewer than four that answer, `create`
   says "not ready".
10. **The leader value of a journal says who writes it.** A new journal has no
   leader, and everyone appends. A program claims it, and is then the only
   writer, until somebody releases the journal. The cell holds no mode and
   takes no part in this: `set_leader` goes to the journal.

## The placement of a journal

`paros-control` places any shape by the same rules
(`crates/lib/paros-control/src/cell/placement.rs`):

- Two nodes of one journal are never on one machine, spares included. So the
  loss of one machine takes one acceptor at most, also after a heal.
- The same holds for each other role. Tasks of different roles share machines.
- Every task of a new journal is on a machine of its team.
- The matchmakers are on the three members that carry the fewest members of other
  journals. The spare matchmakers are on the other machines of the team, the
  spares of the team last.
- The replicas, the controllers, the proxy leaders, the batchers and the
  unbatchers go, role by role, to the machine of the team that answers and has the
  fewest tasks. On a tie, a replica goes to the last one of the team, where the
  spare node is: a member also keeps its votes, and a spare node has none.
- A shape survives the loss of one machine, or the cell refuses it.

A replica, a proxy leader, a batcher and an unbatcher have an index in place of
an id. When their machine lost its disk, a new machine at the address runs the
same index, and the configuration of the journal keeps the address. It runs a
proxy leader, a batcher and an unbatcher at once, but a replica only with its
seat, because a replica answers for a store. One proxy leader, one batcher and one unbatcher are
enough to work, so three of each live through the loss of two machines at one time, as
the nodes of a journal with two spares do. Then other machines take the places of the
lost ones.

A journal has three replicas, `2f + 1` for the loss of one machine (Matchmaker
Paxos §4.5). They hold every chosen record and answer the writes. A handle reads from the nodes. The nodes
drop their votes on a record once two replicas hold it. A replica makes no promise and casts no vote. So when a replica
finds its own store damaged, its machine deletes the store and runs it again with
an empty one, under the same index, and it learns the records again from the nodes
and the other replicas.

The four nodes are the grid of Compartmentalized Paxos (§3.2), in the order of
their ids: two rows of two. A write needs one whole column, and a new leader
reads one whole row, so each write goes to two of the four. The grid
lives through the loss of one machine, as three nodes on a majority do. It does
not live through two at the same time: a grid that does is 3 x 3, on nine
machines.

A cell needs four machines, because no two nodes of a journal share one. With
four, a journal has no spare node. With five it has one, and with six or more it
has two.

## Copysets

A journal is lost when two of its four members lose their disks. With a free
choice of machines, many journals use every group of four, and any two
machines that fail together lose a journal. So the journals share a small
number of groups, the **teams**, as the shards of FoundationDB do
([Copysets](https://files.usenix.org/s3fs-public/cdn/atc13-cidon.pdf), Cidon
et al., USENIX ATC 2013).

- A new journal is on one team: four members and up to two spares. Its matchmakers
  are on machines of the team too.
- The cell wants 5 teams for each machine, the default of FoundationDB
  (`DESIRED_TEAMS_PER_SERVER`). Two teams share at most one machine in
  a cell of 26 machines or more that all answer.
- FoundationDB builds 5 teams for each machine in total, so one machine is in
  about 15 of them. Here a machine is in about 5, as in the paper. A shard of
  FoundationDB survives the loss of two machines of its team. A Paxos journal
  does not, so it needs fewer teams.
- A new team starts from the machine that is in the fewest teams, then takes
  the three machines that overlap the least with the other teams. FoundationDB tries
  random teams and keeps the best one. `paros-control` has no random value, so it
  finds the best of all the groups.
- When the cell has its teams, a new journal takes the team with the least
  load. A machine that is in fewer than two teams gets a new team first.
- A team is the set of the addresses of the nodes: the replacement of a lost machine is in the
  same teams. A machine at another address that takes the seat of a silent one is not:
  see "Limits".
- A team gets no new journal while it has a silent member, a silent spare that
  another machine can replace, or too few spares. The cell builds another team,
  so it can have more teams after some machines were silent.
- No record names a team: the bookings show them. So the number of teams can
  change later.

A cell of five machines has five possible groups of four, and the rule wants
seven, so every group is a team. Copysets start to matter in a larger cell.

## Scenarios of the simulation

`crates/sim/parosd-sim` draws them at random: it runs five machines (and one
campaign each with four, with six and with eight), forms the
cell, creates journals in it and writes to every journal under faults. Some of its
clients append beside each other, claim the journal and release it (rule 10). It
covers the first three of this list, and `every_first_machine_is_replaced`,
`create_right_after_a_takeover`, `machine_reads_an_old_state`,
`machine_dies_before_its_manifest`, `machine_loses_its_disk`,
`machine_joins_with_no_controller`, `first_machine_loses_its_disk` and
`open_while_the_journal_heals`. One campaign runs two
cells beside each other, whose machines and clients know the addresses of both: no call
and no machine crosses. The machines run the real controller, so it
also covers `create_answer_is_lost`, `controller_dies_after_its_write`,
`too_few_machines_answer`,
`controller_is_slow_not_dead`, `controllers_race_for_the_takeover`,
`reference_of_a_dead_process` and `late_register_of_a_lost_machine`. A test of
`parosd` covers `old_disk_comes_back`. `crates/bin/parosd/tests/client/scenarios.rs`
has one test for each scenario of a client: `two_tenants_use_one_name`,
`create_answer_is_lost`, `two_clients_create_one_name`,
`reference_of_a_dead_process`, `machine_reads_an_old_state`,
`open_while_the_journal_heals`, `client_knows_one_dead_machine` and
`journal_goes_on_with_no_controller`.

| Scenario | What must hold |
|---|---|
| `cell_forms_while_machines_restart` | A cell forms once, also when a machine restarts at any step of `cell init` |
| `cell_restarts_as_a_whole` | Every task comes back from the manifests, before the control journal answers |
| `two_tenants_use_one_name` | Each tenant opens its own journal, and lists only its own |
| `create_answer_is_lost` | A repeat under the same request id gives the same journal, never a second one |
| `two_clients_create_one_name` | One request gets the name, and the other one is refused |
| `controller_dies_after_its_write` | The next controller answers the journal that the old one created |
| `controller_is_slow_not_dead` | An old controller that comes back writes nothing more |
| `controllers_race_for_the_takeover` | One of them leads after the faults stop |
| `reference_of_a_dead_process` | A call never reaches a later process at the same address |
| `machine_reads_an_old_state` | It answers "not ready", or a state that holds all that any client created before the call. It stops no task |
| `machine_dies_before_its_manifest` | It formats the task again, and the task made no promise before |
| `machine_loses_its_disk` | It comes back under a new id, each journal heals on its spares, and the new machine takes the seats of the old one |
| `every_first_machine_is_replaced` | Each one loses its disk, one after the other. The cell then restarts as a whole, and every journal has its spares |
| `too_few_machines_answer` | `create` says "not ready", and works again when four machines answer |
| `create_right_after_a_takeover` | The new controller knows few machines, and the journal still has its spares |
| `machine_joins_with_no_controller` | A new machine gets the plan from any machine, and reads the control journal |
| `first_machine_loses_its_disk` | It never forms an empty copy of the control journal |
| `late_register_of_a_lost_machine` | A late first call of a lost id does not put its replacement out of service |
| `old_disk_comes_back` | The id was registered and replaced: its machine stops, and the replacement stays in service |
| `open_while_the_journal_heals` | The client reads and writes from the configuration that `open` gave |
| `client_knows_one_dead_machine` | The client reaches the cell through another machine |
| `journal_goes_on_with_no_controller` | The journals take writes and reads. `create` says "not ready", and works again when a controller leads |

## The election

The module `election` of `paros-client` elects one leader. Each candidate is a
library in its own machine, and the journal of the election is the only server.

- **Sessions.** A candidate opens a session with a `Join`, and the position of
  that record is the name of the session. The oldest open session has the turn.
- **Terms.** The number of a term is the position of the record that gave the
  turn to its session. So a term has one holder, and terms only grow.
- **Registers.** "I am alive" is a message, never a record: a slow disk delays none.
  Each machine that carries the journal of the election has a register
  in memory, as a coordinator of FoundationDB has. It holds the highest beat number of
  each session, and a random number of its own start. A candidate sends a beat with a new
  number to all registers each 0.5 s to 1 s, and does not wait for the answer to the one
  before: a slow answer delays no beat. The beat counts when a majority of the registers in
  force answered it. A register says who is alive, and never who leads.
- **The end of a session.** The candidate resigns, or another candidate writes an
  `Expire`. It does so only after a majority of the registers in force each showed it
  no newer beat of that session for one common window of `Config::timeout`. A
  register that restarted, or that does not answer, shows nothing: its window starts
  again. So a restart of every register ends no live leader, and a dead one is ended one
  timeout later. A new leader needs the journal, so two wrong registers can cost a
  term and never give two holders to one. No clock is compared between two machines.
- **The lease.** A leader leads for `Config::lease` by its own clock, from the earlier
  of two times: it sent the last beat that counted, and it began the last read that
  showed its turn. So a leader that is cut from the registers or from the journal
  stops. The lease is shorter than the timeout,
  so it stops before the others replace it, while the two
  clocks run at about the same speed.
  By default a lease is 14 s and the timeout is 17 s. The lease outlives one lost
  answer of a read (3 s) when each other read takes up to three quarters of that
  (`Config::lease_for`). A call on a link that carries large data can take longer than
  that. What the lease does not cover is L39 in `docs/design/known-limits.md`. The price: when the machine of the controller
  dies, the cell usually has a new one after 18 to 20 s.
  Writes to the journals go on in that time. A controller that stops in order
  resigns, and the next one does not wait. A controller also resigns when two calls of the
  control journal in a row had no answer (`Rules::silent_calls`). A call counts only silence,
  so a slow read of a long control journal takes no turn.
  A candidate that waited can have little of its lease left when its turn
  comes: then it waits for one more beat before it leads.
- **A lapse is final.** A session with no beat that counted for one lease is over for its own
  candidate, which gives it up and joins again. A late answer brings nothing back.
- **A candidate that cannot read.** Its beats can still count, and they alone
  would keep its turn for ever. But only a read to the end of the journal gives
  it a term. So a candidate stops its beats when no read reached that end
  for one lease, also when it leads. Its session goes silent, and another
  candidate ends it.
- **The registers follow the losses.** The journal says which registers are in force:
  every one, until a record `Hand` names a set. When just a majority of the set
  answers, the leader puts the ones that answer in force, three at least. A register
  counts as lost only after one timeout, so some of the others can have stopped just now.
  So the leader asks each of them again first, and leaves out the ones that do not answer.
  A register whose machine lives and that gives no answer counts as lost later, after two
  timeouts: each call to it ends in silence only after one.
  With fewer than three left it writes nothing and asks again. When a lost one is back and the leader heard
  it for four timeouts of its own term, it takes it in again, when every register of the larger set answers. So a new leader takes back
  at once no machine that only it reaches, and one broken link costs few changes of controller. `Hand` also ends every open session, so
  each session has one set for its whole life, and nobody judges one session with two
  sets. The leader ends its own lease before it sends the record. The price is one
  change of controller for each new set. So a cell of six keeps a majority of its registers when it
  loses three machines one after the other, when the leader wrote the smaller set before the
  next loss: about one timeout after each, and the time to ask the others, a call or two. The journals of the cell can still stop at the third
  loss: #2297 (a cell of six with no controller).
- **The term is no lock.** What the controller changes needs a fence: the
  winner takes the control journal with `SetLeader`, and the control journal
  then refuses the writer before it.
- **A write with no answer** goes again only as a new command. A command of a
  session that ended does nothing.
  A join carries no session. One that lands after its candidate left opens a
  session that gets no beat, and it can hold the turn for one timeout.
- **The length of the journal.** Only a join, an end of a session, a new set of registers and a
  checkpoint are records, so the journal of a cell at rest does not grow. The leader
  writes a checkpoint each 256 records, and truncates. The records that the others
  write before a checkpoint or inside it stay in the journal.

`crates/sim/election-sim` judges these rules under the faults of
`journal-sim`. No model checked them:
#1949 (questions for a model check) holds the question.

## Limits

- After the controller dies, `create` says "not ready" until the election ends
  the silent session and the next controller read the control journal:
  usually 18 to 20 seconds with the default times. A client asks for longer than that.
- The placement knows only what its caller says about the machines that
  answer. A machine that dies right after that can be a member of the new
  journal, and the spares then heal it.
- A set of three or four registers in force stops the election when two of them are gone at
  one time, also while machines out of the set run. Example: six machines, two of them lost
  and back for less than four timeouts, then two of the four in force lost. The cell has no new
  controller until one of the set is back. Its journals still take writes.
  The two losses can also come after the two answered the last question of the leader, and
  before its record lands.
- When a machine lost its disk after it took the plan, `cell init` asks the two
  journals of the cell whether they go on without it. The plan alone cannot
  tell: a journal can have moved to its spares since. It says "ready" when each one answers a read,
  is in no move, and enough of its nodes and matchmakers in force run for a new
  leader. Else it ends with an error that says so. A cell with no leader at that
  moment gets the error too, so the operator tries again, and empties the
  machines only if it stays so.
- A journal has two spares at most. When more machines of one journal are lost
  before new ones took the seats, it can stop for good. With an empty machine at the
  same address, that takes one election at most, then one record for each journal, then
  the time that a journal needs to move. With no such machine, the 60 seconds of silence
  come before.
- The new spares of a silent machine scatter the journals of its teams. Each journal
  gets the machine with the fewest tasks, so the journals of one team can get different
  ones, and move there after the next loss. Then more groups of four carry a journal, and two
  machines that fail together lose one more often. And when the silent machine was a member and comes back,
  its team has three spares and gets no new journal. A cell of eight machines or fewer
  has few groups, so it hardly changes there.
- The registers of the election stay on the machines of the plan, six at most, and three at
  least are in force. So a cell of more machines can lose any number of the others for good,
  one after the other, but only four of these. After a fifth one the cell has no
  controller. A new empty machine at the address of a lost one takes its register.
- `parosctl <thing> status` and `parosctl cell init` take the descriptions of the two
  journals of the cell from the first machine that answers. It can be one that did not
  read the last seats yet. Then `status` shows an older cell, and `init` can
  refuse a cell that healed.
- With no whole column of the acceptors of the control journal left, a write of the
  controller never ends, and a linearizable read waits for it (Compartmentalized Paxos
  §3.4). So two machines that hold a whole row of five can stop listing the journals:
  the controller writes that the machines are gone. `parosctl cell status` then says
  "Nobody could list all the journals of the cell". It lists them again when enough
  machines are back.
- While the machine of one replica is down, a client waits for its own re-send,
  0.5 s or more, on about every second write. No write is lost
  (#2090 (a silent replica slows writes)). `parosctl cell status` says that some
  writes are slow.
- A new machine runs the proxy leaders, the batchers and the unbatchers of the
  one that it replaces before it has their seats. `parosctl <thing> status` counts them as
  down until the seats are there: no call says that they run.
- `parosctl cell status` counts a replica that starts from an empty store as whole while
  it catches up. `parosctl journal status` says how much of the log it holds.
- While two of the three replicas of a journal are silent, the journal takes writes, but its
  next move does not end, because `f + 1` replicas must hold the log. It ends when other
  machines have their places and hold the log, after 60 seconds and the time of the
  copy. In a cell of four machines with two of them gone, no machine is free for them.
  Two replicas that lose their stores at one time are one loss more than `2f + 1`
  replicas live through, and the fault engine never makes it.
- The leader takes the unbatchers in turn and skips no lost one: with one of three
  gone, one copy of a write in three gets no answer, and the client sends a new copy until one
  does. A client passes over a batcher that does not answer (D20 of
  `docs/design/paper-departures.md`), but a new client does not know which one that is.
- In a cell of four machines, a lost node has no spare: the journal goes on with
  three nodes, and heals when the lost machine joins again with an empty disk and
  takes its seats. A machine that lost only the store of the node keeps its id, so it
  gets no new seat and the journal does not heal. The campaign of four
  machines covers a machine that is down and comes back. No campaign covers a
  store that is lost there: the fault engine takes no store that the journal
  cannot replace.
- While a node of a grid is down, the leader gives no write to its column in the
  rounds that skip, so one column takes every write. The first leader that meets
  it opens a few more rounds: the cost is in L32 of
  [`known-limits.md`](known-limits.md).
- A machine that is gone and never comes back gets no replacement: its journals
  heal on the spares that are left, and the leader skips its proxy leader (D14 of
  [`paper-departures.md`](paper-departures.md)).
- A booking grows by two or three ids each time that one of its machines loses
  its disk, with no bound. Its description and the checkpoint grow with it.
- A machine that was down while each machine of its newest description was
  replaced finds no task of the control journal. It does not ask the others for
  a newer description: only a machine with no plan asks. And a new machine keeps
  the old descriptions when such a machine gave them.
- A journal that healed on a spare stays there when the replacement comes. So
  its members in force can differ from the ones of its team, and the journals
  of one team can be on more than one copyset.
- The address of a machine never changes.
- A machine that starts at the address of another one takes its place for good
  when the cell does not know its id: the cell cannot tell it from a machine that
  lost its disk. That is an empty directory, or an old disk that came and went
  before its machine could register.
- A machine that is not registered yet already answers that the nodes of the id
  in service at its address are lost. So the control journal and the journal of
  the election heal with no controller. When the disk of that id comes back
  first, its nodes are whole and can become members again.
- A machine whose old disk comes back runs the tasks of its manifest until it
  read the control journal. Only then does it know that it was replaced. Its
  stores are whole, so these tasks break no promise.
- The id of a cell is no secret and no right: it stops a mistake, not an attack.
  The packets of the journals carry no cell id: they go to the id of a task, in the
  configuration of its journal.
- One set of write limits holds for the whole cell, from its birth.
- A tenant is a name space, not a wall: there is no access token, so any
  client reads every tenant. There is no quota either.
- The cell deletes and moves no journal and no tenant.
- No task with a store leaves a machine that works, except an acceptor or a matchmaker whose
  seat another machine has ("An acceptor that works leaves", "A matchmaker that works leaves").
  So a new machine has no store until a new journal or a heal gives it one (#2453 (the
  controller carries a journal to its target)).
- The format of the bytes is version 6. It is not frozen.
- **A newer version stops the older machines of its cell.** A machine that meets a
  record of the control journal that it cannot read stops, and names its position
  (`Cell::READS_ALL`). So after the first such record of a newer controller, the older
  machines stop, until too few are left to read the control journal. The ones that still
  run know nothing of the record, and decide nothing. The journals wait until enough
  machines run the newer version. No record is lost. Anything else that writes such a
  record there stops the cell in the same way.

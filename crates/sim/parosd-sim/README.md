# parosd-sim

The simulation of a cell. Test only.

Five machines (four and six in one campaign each) run `parosd::run` on the simulated network and disks of
moonpool-sim, under the nine fault levels of journal-sim. A program forms the
cell with `Client::init`. It stops `cell init` in the middle and starts it
again, or runs two at the same time. At the levels where no disk is lost, it runs
`cell init` again while the cell is in use.

Then the program asks the controller of the cell for tenants and for one
or two journals, with real calls. The seed draws how many of them, and how many
blocks, the cell must hold. `run` tries again until all of that is done, so a wait
ends on what the cell holds, not on a time. The faults run beside it for at most
100 seconds, and the attacks of `src/line.rs` for 160. In waves, and when every
first machine is replaced, both stop together. The run then ends as "The end of a run" below
says. The report prints the longest time of each step, of the whole end of the
run, from each stop and each return of a machine (`after a stop: ..`, `after a return: ..`) until its waits ended, and the most of
one budget that a cell used (`not settled or silent after one fault`), each with
its seed. So a cell that gets slower to heal shows before it reaches the limit. The two times
`from the last fault or attack` count from the later of the last fault and the last attack. They leave out the
time that the run waited for a second cell. When the run failed before its quiet tail, they
count from the start of that tail. The controller is the one of `parosd`: every machine
is a candidate, and the one that has the turn serves. The program sends some
requests again, also after their answer, and leaves some calls just before their
answer. Each machine reads the control journal
and runs its tasks.

On about three journals of five, one to three clients then write one hash chain, through
`paros_client::Journal` (`src/chain.rs`). They take the place of the writer from
each other, read ranges, truncate below the last block, and leave in the middle
of a write. About half of them have no patience: after one call with
no answer they open the journal again and make the call one time more.

On about two journals of five, the clients write no chain (`src/chain/open.rs`). Two
or three of them append beside each other, because everyone writes a journal that
nobody claimed. Some stop to wait in the middle of an append, and then ask for its
outcome. On most of these journals a client also claims the journal and writes alone.
It releases the journal, or it leaves and does not, and another client releases it.

`src/line.rs` brings more faults. The call of a controller that takes the
control journal gets no answer, comes late, and lands just before the call of
the next controller. So a machine that has the turn is refused. A controller
stops just after a write that it owes an answer for, or just before it writes a
new journal, which the fault engine already protects. It gets no answer for a
creation that landed. And a read of a controller is so slow that its answer comes just after
the lease ran out, while the machine hears nothing from the journal of the election. Or
its reads get no answer in that time, and it gives its turn up.
On some seeds, the control journal answers no truncate while faults run, and in
the quiet tail until a creation landed. On the others, one truncate in two gets
no answer while faults run. And a machine fails to read the control journal while
a client asks it for a new journal.
Each seed draws which of these it has (moonpool's swarm of operations), and a
slow read at the takeover and one while the controller serves are two draws. One seed
in eight has them all. A late call and a slow read can strike each new controller, and
then none works. So the seed draws how many may strike in a row, one to three,
before a controller answers for a creation. On one seed in eight the row has no end
while moonpool's faults run.

The faults come in one long window, or in waves: two windows with a pause
between them. A machine restarts every few seconds in most windows, and
after a controller died the cell needs 14 to 19 seconds before the next one can
start. So in a long window few controllers serve, and only a seed in waves
surely strikes one that does. Where machines restart, most of these seeds stop the
machine of the controller that serves when the last window opens. With timed
restarts the journal of the election then seldom has a quorum for long enough to
give the turn to another machine. So a few more seeds in waves (`cell aimed`) have
no restart, power loss or wipe by the fault engine: a machine stops only when
`src/line.rs` stops it, or when its own disk failed. The network, the disks, the
clocks and the CPU fail as at each level.

A journal is seldom created while the faults of a long window run. On three seeds of four the program forms
the cell before the machines restart, and on most of them creates a first journal. With one long
window it waits up to two minutes for it, and its clients use it for 20 seconds. The
network and `src/line.rs` already fail then, but a count of a case under faults
starts only when machines can restart. On the other seeds the cell forms while they
restart.

In a third kind of run (`src/replacements.rs`), every first machine loses its
disk, one after the other, and then the whole cell restarts. After that, no
machine that the plan names is left. One loss in two goes to the machine whose
controller serves. `src/line.rs` cuts, stalls and delays no controller there,
because the cell needs one that serves after each loss. On the
seeds that draw it, it still stops one just after a write or before a new journal,
and it loses the answers of truncates. The
fault engine decides whether a machine can lose its disk, so a hard level can
end before the last first machine is gone. The test at `Calm` requires that it
gets there (`a_cell_outlives_every_first_machine`). The client asks for the second
journal just after a machine lost its disk, or 90 seconds later when none did, or
when the faults stop: the controller must not book a member on that machine.

In a fourth kind of run (`src/neighbour.rs`), a second whole cell is beside the
first one on the same network, with its own program, faults and judges. Once `cell init` gave
the cell its id, each machine starts with that id and the addresses of both cells, in a
random order. A lost caller sends each call of a cell, with the id of its own cell, to
machines of the other one. A client gets the addresses of both cells and one id.

In half of these runs the two cells are in one universe (`src/one_universe.rs`): each cell has
half of the buckets, and its program takes names of that half. No directory exists yet, so the
harness gives the map of the two cells to each machine, at a moment of its own after both
cells are formed. In the other half the two cells are two universes that use the same names.

moonpool's fault engine chooses the faults. It takes down and wipes as many
machines as the journals can lose, never more. After the faults stop, `cell init` must say that it is ready, also when a
journal moved away from all of its first members. Each journal must settle, take a write and give back
every write that it acknowledged. A client that has only the name of a created
journal must read it. Every machine is then in service, under the id
that it has, and the cell has a created journal. Every machine must give the same
tenants and the same journals. One controller must stay: between the looks nobody
else takes the control journal, and it creates a tenant before them and after
them. After these judges one machine stops and starts again. It then reads a
control journal that starts at a checkpoint, and the cell must come back to the same
state.

In a fifth kind of run (`src/large_files.rs`), the stores of the machines have the file sizes
that parosd ships: a pair of 64 MiB, and not of 64 KiB. The files reach a few megabytes at
calm, so no run fills one. The test `a_cell_holds_on_the_stores_that_parosd_ships` checks
that a file grows past 1 MiB, which no small store writes.

## What turns a seed red

- **One cell**: two machines hold two plans.
- **Reign**: a controller does a step that needs the turn, and the journal of
  the election gives the turn to another machine or to nobody. Or a machine
  takes the control journal, and that is not its step. Or a writer wrote after
  the next one took the journal. The judge reads the election with
  `truth.rs` of election-sim. A member reads several pages at once, so a later record can
  show first: the judge reads the records below the first one that no read showed, as each
  member does. On half of the seeds the election reads pages of 1 to 8 records, so that this
  comes up. A record that the journal let go and that no read showed turns the seed red. It
  judges each step, and each call that changes the
  control journal when it leaves: also the lease must hold then, from the last beat that a
  majority of the registers took and from the last answered call of the journal of the
  election. The fence of
  the control journal judges a call that lands late.
- **Tries** (`src/terms.rs`): a controller that the control journal refused takes it
  again with no answer of the journal of the election to a call sent after that, serves while a write of a creation or
  a registration has no answer and is not settled, or keeps its turn after two steps in a
  row whose calls to the control journal had no answer. Only a refused write or takeover counts as a refusal here: not a
  refused truncate, and not another writer that the controller finds in a read. The
  call is the last one that this journal answered.
- **Create**: one request gets two answers, a request that was served finds its
  name taken, or the control journal does not hold the creation where the
  answer says. Or one request has two records, or a second client gets the name of
  a journal that exists. Or the cell creates a journal while fewer machines answer
  than it has members, or creates none when they are back.
- **Declared**: at the end, a new journal still waits for its machines in what the
  controllers told the fault engine: the controller did not take back a journal
  that it did not create. A machine that is gone for good can have left before it
  formatted its stores, so nobody waits for it.
- **Booked**: a machine runs a task that the control journal does not book
  there.
- **Seats**: a journal is born with fewer spares than the machines in service can
  give, or with a member on a machine that lost its disk before the controller
  looked. Or, after the faults stop, a journal has fewer than three controllers, or a
  task with an index that no machine in service carries. Or it has fewer nodes, or
  fewer matchmakers, on machines that run than at its birth, while a machine that runs
  has none. Their addresses can change. Or a machine that lost its disk is in the cell, and it never
  ran a proxy leader, a batcher or an unbatcher that the machine before it had in
  one of the two journals of the cell. The judge reads the records itself, and does not ask the rule of
  the controller.
- **Spares**: a node that has its seat gets the call to retire. The matchmakers refuse the
  node for ever, and its machine gets no other one. Only the node that another one replaced
  may leave.
- **Withdraw**: a machine deletes the store of a node that the cell did not take out.
- **Taken out** (`judge/taken_out.rs` of journal-sim, on each journal of the cell): a
  configuration in force names a node that the cell took out, at that time or later.
- **Whole** (`src/whole.rs`): after the faults stop, the cell is whole on the
  machines that run. It has six parts: one controller serves and stays; every
  journal has its members on machines that run, and takes a write; the cell creates
  a tenant and a journal; every journal gives each record that a client got an
  answer for; every machine gives the same plan, tenants and journals; and the
  controller and `status` say the truth of each machine. The report counts how
  often each part held, and an error of the quiet tail starts with its part
  (`whole: one state: ...`), when the machines formed a cell. The
  names below say how a part is judged.
- **Shape**: two tasks of one role of a journal are on one machine in service.
- **Whole again**: after the faults stop, a machine does not run a task that is
  booked on it and that keeps nothing on disk, or a replica. A task that ended
  does not run. Or a replica that lost its store does not hold again what it
  reported. Or a node that another one replaced is still booked with its store on a machine that runs, although
  enough other nodes and matchmakers can go on. A machine that the harness holds down is judged from the time that it
  is back.
- **Report**: a watermark that a node or a replica writes to its store, or that
  leaves it, names a slot that its store does not hold (`HeldSlots` of
  journal-sim, which has the controls).
- **One state**: a machine that is asked for a created journal says that there is
  none, or gives a description that the control journal never held, or held only
  before the position that the client names. The client names no position, as a new
  client, or the position of the creation or of the newest description. A booking grows when a machine is replaced,
  so a machine that is behind may give an older description. At the end of a run,
  each machine must give the last one.
- **Format**: a matchmaker does not read back all that it wrote to its store,
  or a node, a matchmaker or a replica finds its store gone or new and no fault
  took it.
- **Ready**: after the faults, when each journal settled, `cell init` refuses the
  cell: also a journal that moved away from all of its first machines answers
  then. Or it says "ready", also while faults run, but a journal of the cell lost
  the stores of more nodes or matchmakers in force than it can lose, and the
  harness knows nothing newer for 20 seconds. The faults of a run never bring a
  cell that far, so only the control shows that second half red. It reads the
  newest configuration alone, not the older ones that a move still needs: the
  tests of `parosd` judge those (`init_never_says_ready_for_a_cell_that_healed_by_half`).
  A person runs `cell init` again and again in every run whose cell forms while
  faults run. With a machine gone for good, it says anything else than that this
  machine did not answer.
- **Lost task**: a task runs again after its machine lost its disk.
- **One id**: a machine has another id than at its last start, and no fault took
  its manifest.
- **Service**: the cell replaces a machine that still has its disk, or takes the
  `register` of an id that no machine has. The program sends such calls from the
  time that the cell is formed, and again in the quiet tail.
- **Votes**, **stores** and **agreement** (the judges of journal-sim, on each
  journal of the cell alone, `src/journals.rs`): a node forgets a vote, a store
  does not read back what it wrote, or two nodes hold two values, two
  configurations or two sets of matchmakers where the protocol allows one.
- **Fence**, **views** and **one lead** (`src/calls.rs`, on each journal of the cell,
  from the calls that its machines get and answer): a journal takes a write or a
  truncate of anyone while one program claimed it, or of a writer after its release.
  Or a refusal does not agree with the view that it carries. Or a writer whose lead
  ended leads again: each claim has a new uuid. Only a claim that got no answer and
  that its client made again can win once for each of its requests, with a
  release between.
- **Writers** (`src/calls.rs`, on each created journal): a write or an append lands two
  times or in pieces, lands after its refusal, or lands before a write that was
  acknowledged before it was sent. The clients judge their side too: each
  answer names the position where the records are, and a refused append is never
  there.
- **Wall** (`src/wall.rs`): a machine opens or lists a journal for a namespace that
  does not have it. Every journal of a run has the same name: the two are in two
  tenants, or in two namespaces of one tenant that has a third one with no journal. A
  stranger asks for that name in a namespace with no journal: on half of the seeds
  while the faults run, and on each seed after them.
- **Paros** (`src/guest.rs`): a person gets a reserved name, or creates or writes
  something in the tenant `paros`, or the refusal does not name the reason. A
  guest asks on half of the seeds while the faults run, and on each seed after them.
- **Cell** (`src/neighbour.rs`): a machine or a controller does a call that names
  another cell, or answers it with anything else than the refusal. Or a machine of one
  cell is in the state of the other one.
- **Place** (`src/one_universe.rs`): a machine that has the map of the two cells answers for a
  namespace of the other cell with anything else than "not here", or its controller does so for
  a creation there, or a client that has only the first map of its own cell does not find a
  journal of the other cell after the faults stop.
- **Ledger**: a journal gives a record more times than it was sent, gives one
  that nobody sent, or loses an acknowledged one.
- **Chain**: a block of a created journal whose clients write a chain does not carry its position, or does
  not link to the block before it. Or a write that ended with "another program
  took the journal" is there, or a client lost its place and no other client
  tried to take it. Or a write with no answer changes its end after a client took
  the place of the writer: from then on all its blocks are there, or none for ever.
- **Liveness**: the cell does not end its work, or it or a journal does not settle
  after the faults stop, or
  no controller stays, a machine does not come in service, or the control
  journal does not get shorter.
- **Health**: a controller heard an answer at the address of a machine whose disk is
  lost, and does not say that this machine is silent. One such answer can be on its way at
  the loss. It holds from the first ask of a run to the last one. After the faults stop, the controller
  says of a machine that it answers when it does not, or the reverse. Or it names
  other tasks of a machine than the cell books on it, or a lost task as one that
  runs. The
  judge looks at the cell as the faults leave it. Then the harness
  holds one machine down, and the judge looks again: on half of the seeds with a whole cell,
  and always when another machine lost its disk before, or when some journals can
  heal without a machine and others cannot. It takes only a machine that every
  journal can heal without or go on without: the nodes in force that are left are
  a quorum of each phase, most matchmakers in force are left, with enough stores
  for the set, a majority of the replicas is left, and each role with no disk
  keeps one task. And most registers in force of the election are left, because the
  judge waits for a controller.
- **Lost machines that stay away**: while the machine that is down, and one that
  lost its disk before, stay away, a journal takes no write, does not move its
  matchmakers off them, or, when it has
  enough spare nodes to heal, does not settle. After every journal healed, the
  harness stops one more machine in the same way, and the judge starts again: up
  to three machines are down at once in a cell of six. A machine that comes back with an empty disk is a
  new one: no task of the old one runs on it.
- **Short of a spare node**: a journal of four machines has no spare node, and one
  of five machines has none while one machine is down. It cannot heal without one
  machine more, so the machine that stopped last comes back at the end, and the
  ones before it stay down. Before that, the journal takes a
  write, gives every record and moves its matchmakers off the machine, and the
  new set serves. After it, every journal settles, every task with no disk runs
  and `status` tells the truth.
- **Status**: `parosctl <thing> status` shows as one that answers a machine that was
  down for the whole command, or one whose address a new machine has. Or it shows a
  journal that is short of a role, and does not name a role on such a machine. After the
  faults stop, it does not come to the truth: the machines with their members
  and spares, the controller, and each journal with its members, its spares, its
  roles that are down and its fault tolerance. Or it takes longer than its time limit.
- **Numbers** (`src/numbers.rs`): what a machine records of itself is not what the
  harness saw. At the end of a life of a machine that stops before the run
  does, the writes of its stores and the
  packets of its tasks are the ones that passed at the ports of the harness, and no
  call, task or controller is left. When the cell is whole, one machine says that
  it is the controller, and each one says how many tenants, journals and
  tasks there are, and how far it read. The machine of each leader says that it leads,
  and the machine of each journal controller says if it waits for a spare. The output must change nothing: a seed that
  keeps the numbers and the same seed that drops them go the same way. In such a pair
  the judge of the waits is off, because it takes time until the numbers are true.
- **Load** (`src/load.rs`): the load that a machine reports is not the one between two
  readings of its host, one after the other, in one life. A number that the host does not
  tell is there. Once the faults stopped, a report has a load that the machine did not have since
  the controller ended its ask before this one (or since the start of its reign or of the machine, when
  there is none), or `parosctl <thing> status` gives none, or one that a controller did not have while
  `status` ran. Or one of the two is none of the last
  four loads of the machine (`NEW`), a fixed bound: no value of the run bounds the age of a load.
  Or the control journal grows while nobody uses a whole cell.
- **Stop**: a machine stops with no fault of its disk, or an assert fails. Any fault of its
  disk since its start, or damage that is there, explains a stop: the judge does
  not compare it with the error.

At the levels with long down times, in half of the windows with faults,
`src/departure.rs` stops a machine that never starts again, at most one in a run.
The fault engine refuses the stop when a journal cannot lose the machine. No
machine takes its address, so the cell gives its seats with a store to nobody. It gives
its other tasks to the machines that are left, and must be whole with one machine less. A run that replaces every first machine has no
departure, because it needs each address again. An aimed run has none, because
only the stops that hit the controller strike there. On half of the seeds the
departure also takes a machine that lost its disk, before its new id registers.

In the quiet tail, machines stop one after the other and stay away, as long as every
journal can heal (`stay_away`). After each stop, the judge "whole again" waits until
every batcher, unbatcher, proxy leader and journal controller has its place on a machine
that runs, runs there, and runs on no other machine, and until each journal has its spares
again. Only a cell of more machines than a journal has nodes can give a new spare: the
campaign of eight machines does. Only then the next machine stops. Just after each of these stops,
`status` must show the machine as silent, and then the health check and `status` must say the truth
one time. The first questions come while the journals are short of its tasks. A false answer is
asked again, so the true one can come after the journals healed.

Before that, in a cell of more than five machines where machines restart, two machines
stop at one time (`two_stop_at_one_time`). Both have a proxy leader of one created journal,
and they stay away until a client wrote to it: a journal that takes no write is red. The
cell can give their tasks to other machines before that write, so this step does not claim
that one proxy leader is enough: journal-sim proves that. Then
both start again, and the cell must be whole again.

At the levels with rot, `src/rot.rs` also damages every copy of one record of
a node. The store of that node then refuses to load, and its machine must
answer that the node is lost. The fault engine seldom allows it, because a lost
disk uses the same spare. So on half of the seeds, one machine that answers stops
in the quiet tail and comes back without the store of a node or a matchmaker that its
journal can lose. `status` must then say so. On half of the seeds, one does the same
without the store of a replica: `status` does not name the replicas, and the replica must
hold again what it reported.

Each run ends with a record of a newer version (`src/newer.rs`): the program takes the
control journal and writes a command, a record or a checkpoint that the machines cannot
read. Each machine that reads it must stop and name its position, no controller
writes after it, and the cell creates nothing. After two or three stops nobody can read that journal, so the
other machines go on and know nothing. With two cells, a cell does this only when the
other one asks it nothing more.

The network of a machine also loses the first garbage collections of some moves
of a journal, so that a `status` can run in the middle of one. The leader sends
them again.

## The end of a run

The cell ends a run with the check of journal-sim (`journal_sim::end`; "The end of a run" in the
README of journal-sim). `src/program/settled.rs` names what a settled cell is. All of it must be
true at three looks in a row, one timeout of the election apart:

- A controller serves, and it is the one of the look before. The control journal did not grow
  since then: nobody asks the cell for anything.
- Each machine that runs answers under an id that is in service.
- Each task has its seat, and runs on the machine that has its place, and on no other one. Each
  journal has its spares.
- The judge `settle` finds each journal settled, in the leadership of the look before, and each
  member and each replica learned a write that had its answer after the faults stopped.
- No matchmaker in force is on a machine that is gone.
- The tasks with no store are even over the machines: the balancer of the controller has no move
  left, on what the harness knows itself.
- Each machine that runs gives the plan, the tenants and the journals of the cell.
- The controller, `status` and the numbers say the truth of each machine.

A look first reads what the harness knows itself. It asks the machines only when nothing is open
there. A rule that no time heals (another plan, a value that nobody wrote) makes the run red. It
does not end the wait: the run goes to its real end, and every judge then sees it.

**One budget** of 180 seconds goes from the last fault. The cell ends its work in it, each journal
takes a write, the cell settles, and each journal takes one more write and gives every record. The
README of journal-sim says what is charged. Each act of the harness on a machine after that, a stop
or a return, starts a new budget of the same size, and the same check runs again, for the cell
without the machines that stay away. There the last work starts at the first look that finds the
cell settled, and three looks in a row after the last write decide. The clock runs until then.
After the faults, the cell also proves three looks in a row before the last work, so there an
idle cell must still take a write.
A return changes the cell as a stop does: the election takes
the register of the machine back, and that ends the term. A step in which the harness does nothing
to a machine gets no new budget.
So the cell can be slow, and the run is red only when it does not settle or is silent.

## The controls

`src/planted.rs` changes the disk of a machine as a wrong machine would leave
it. `FormatAgain` gives a wiped machine its old id. `OlderManifest` loses the
last "formatted" record. `LosesManifest` loses the whole manifest with no fault.
`LosesStore` loses the stores of the matchmakers of a machine with no fault.
`NoDiskless` is one machine that runs no task without a disk (controller, proxy
leader, batcher, unbatcher) after a restart: the journals still answer on the
tasks of the other machines, and only the judge "whole again" sees it.
`WaitsForSeat` is a machine that lost its disk and runs no task of the machine
before it until it starts again with the seat. `TwoProxyLeaders` leaves a journal two proxy leaders of its three, in a cell that gives no place to
another machine, so the loss of two machines can end its writes.
`ReplicaFormatsAgain` forgets in the manifest that the stores of the replicas are
formatted: a replica that reported then starts empty, and nobody said that it is lost.
`TwoReplicas` leaves a journal two replicas of its three: the machine of the third one runs
it, and no packet reaches it. The cell moves no replica off a machine that answers, so the
journal never settles.
`PastTheEdge` stops two machines that carry members of one grid: that journal
must not settle.
`InitTrustsMachines` takes the disks of two nodes or two matchmakers in force of
one journal at the end, and the harness reads the refusal of `cell init` as "ready". `InitTrustsPlan`
reads its "ready" as a refusal when a journal lost a quorum of its first members.
`RetiresNodes` makes the controllers of the journals ask each node to retire.
`MatchmakersStay` loses what the controllers of the journals send to the
matchmakers while a machine is held down: the sets stay on that machine.
`StopsReading` is a machine that reads the control journal one time after its
start, and then only when a client asks for something that it does not hold.
`LeadsWithoutTerm` takes the control journal with no turn. `LeadsLate` takes it
after its lease ran out, in a step that it began before. `LeadsWithNoBeat` goes on
when no register took a beat of it, and only its reads get an answer. `StopsOnRefusal` is a
controller that keeps its turn after a refusal and does nothing more.
`NewIdOnRepeat` writes another request id than the one of the client, and
`TwoRecords` writes the id of an older request. `TakesOutTooEarly` takes a node out in the
write that gives its place to another machine, before the matchmakers agreed.
`NeverLetsGo` loses each call of the controllers of the journals that asks a node to retire, so the
cell takes no node out. `NeverReleases` loses each call that releases a matchmaker that left, so
the cell takes no matchmaker out. `TakesOutMatchmakerTooEarly` takes a matchmaker out in the write
that gives its place to another machine, before the journal released it. `DeletesRetiredStores` deletes the store
of a node when it is asked to retire. `NeverResigns` keeps its turn
while the control journal does not answer. In nine breaks the harness does the wrong step itself, so
they show only that the judge sees it: `TakesAgainAtOnce` (after a refusal),
`TakesOutTooEarly` and `TakesOutMatchmakerTooEarly` (see above),
`DeletesRetiredStores` (see above),
`NeverSettles` (serves while a write has no answer), `SharesNames` (a second client gets the
journal of the first one), `PlacesTooEarly` (a new journal while too few machines
answer), `BooksLost` (a new journal has a member on a machine that lost its
disk) and `LeavesDeclared` (a journal that nobody created is declared).
`NeverSilent` is a controller whose failure detector never says that a machine is dead, so it
never says that one is silent.
`HealthHidesTask` is one that says nothing of one task of each machine.
`HealthTrustsAddress` is one that takes the answer of a new machine for the one of
the machine that had its address before, and the new machine is never registered, so
that it stays there.
The names in `Status` are a `parosctl <thing> status` that takes no answer for an answer
(`StatusTrustsSilence`), does not look which machine has an address
(`StatusTrustsAddress`), believes the first controller or the first members of a
journal for ever (`StatusKeepsController`, `StatusKeepsMembers`), does not know which
tasks lost their store (`StatusForgetsLostTasks`), does not look at the roles with
an index (`StatusForgetsRoles`), shows the spares of a machine that lost its disk
(`StatusKeepsLostSpares`), gives the first number of records for ever
(`StatusKeepsRecords`), gives no number or one that is too large
(`StatusMiscountsRecords`), mistakes who writes a journal
(`StatusMistakesTheWriter`), hides what a controller waits for or names another
member (`StatusMistakesTheWait`), gives no time to it (`StatusForgetsTheTime`), says a wrong id of its cell or of the one of another
machine (`StatusMistakesTheCell`), says that a machine of another cell is silent
(`StatusForgetsAnotherCell`), shows for a namespace the journals of its whole tenant
(`StatusMixesNamespaces`), and has no time limit (`StatusHasNoLimit`).
`OpensByNameAlone` is a machine that opens a journal by its
name, whatever the namespace. `ForgetsTheNamespace` is a state that gives the journal of
`default` for the one of another namespace: the harness changes the question. `ServesAnyCell` is a machine that serves a call for another cell:
the harness changes the id of the call, because `parosd` always checks it. `ForgetsTheMap` is a machine
that never takes the map of the two cells. `CreatesForAnyCell` is a controller that creates in a
namespace of the other cell: the harness changes the names of the question. `KeepsItsMap` is a client of a universe that never
reads the map again. `ServesAnyOwner` is a controller that creates for a person in the tenant `paros`:
the harness changes the tenant of the question. `WritesToAnyOwner` is a client that
does not look at the owner of a journal. `NamesNoCell` is an empty machine that starts with no cell id and the
addresses of two cells: it enters the first one that answers. `StoresAnotherValue` is a node of the control journal
whose store holds another value than its vote: the judges of the other journals
stay green. `ForgetsARecord` is a journal whose nodes answer a read without its last
record. `InitChangesThePlan` is a second `cell init` that gives another plan.
`ChainKeepsItsEnd` is a client that takes the place
again and links to the last block that it wrote. `ChainTrustsSilence` is one that
takes a write with no answer for one that landed. `AppendsAgain` is one that
appends the records again after no answer, and `ClaimsWithOneId` one that claims a
journal with the same uuid each time. `ForgetsTheClaim` is a node that changes the
refusal of an append or of a write, as if nobody had claimed the journal. `RegistersUnasked` writes the
registration of an id that no machine has. `StopsWithNoFault` is a
machine that stops as if its disk had failed. `NeverSeats` loses
each record that gives the seats of a lost machine. `PassesOverARecord` is a machine that
reads a record of a newer version as one that changes nothing. `NeverReplaces` is a controller of the cell
that leaves the tasks of a silent machine where they are, and `NeverBalances` one that never evens
out the machines. `GivesNoSpare` is one that gives no new
node and no new matchmaker. `KeepsMovedTasks` is a machine that never stops a task that moved.
`DeletesFormerStores` is a machine that takes the new replica for one that holds the whole log, so it
deletes the store of a replica as soon as it reads that the replica moved. `NeverBooks` loses each record
that creates a journal. `ListsAnOldState` is a machine that lists the tenants
without the last one. `FewSpares` books one new
journal in two with no spares. `OpensOld` gives for ever the
first description of a created journal. `NeverTruncates` writes no checkpoint.
`TruncatesAtOnce` tries a truncate with no answer again before it takes a request.
`ForgetsAStore` does not count the writes of the matchmakers, `KeepsACall` counts
one call in a hundred for ever, `HidesTheController` is a cell where no machine says
that it is the controller, `KeepsALead` says of each node that led that it still
leads, `HidesAWait` never says that a journal waits for a spare, and `RecordingDraws` draws a random value for each number. `LoadOfTwoWindows` gives the load of a
machine over twice its time, and `LoadSaysZero` gives a zero for a CPU that nobody
knows. `StatusHidesTheLoad` is a `status` with no load, and `StatusKeepsTheLoad` one that
gives for ever the first load that it saw. `WritesTheLoad` writes in the control journal while nobody uses the cell. A judge
must turn each one red.

`NeverEnds` is a program that never gives back control. No judge runs then: the watch of
the campaign (below) must turn it red.

## Run it

```
cargo build --profile campaigns -p parosd-sim --bin cell
target/campaigns/cell run wipe 12
target/campaigns/cell run wipe 12 6            # a cell of six machines
target/campaigns/cell replay wipe <seed>
target/campaigns/cell waves wipe 4
target/campaigns/cell replay-waves wipe <seed>
target/campaigns/cell replaces calm 4
target/campaigns/cell beside wipe 4
target/campaigns/cell shipped-stores calm 4
target/campaigns/cell older-manifest reboot 8
```

`tests/campaigns.rs` runs each level and each control on new seeds.
`src/must_reach.rs` lists the rare cases that they wait for. The nightly run
is red when none of its seeds reached one of them (`cell judge`). It also shows the ones
that the fewest seeds reached (`crates/sim/journal-sim/README.md`, "The nightly run").

## A seed that never ends

A campaign names each seed while it runs, with the watch of journal-sim
(`journal_sim::watch`, and "A seed that never ends" in its README). It prints a line when a
seed starts and when it ends:

```
parosd-sim: seed <seed> starts (waves wipe, 4 machines)
parosd-sim: seed <seed> ended after 93.1 s
```

A seed that runs for more than 30 minutes turns the campaign red at once. The red line names
the seed, the command that replays it, and the last thing that each cell recorded. The lines
also go to the file that `SIM_SEEDS_FILE` names. Each campaign job of CI prints that file,
also when it was cut. A seed with no end line still ran then.

## Limits

- The disk of a machine never gets full here. journal-sim does that.
- The state of a cell is small here, so one write holds a whole checkpoint. A
  controller never stops between two parts of one. `replicated-state-machine-sim`
  splits its checkpoints.

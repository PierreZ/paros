# parosctl

The command line of a paros universe. Each command names the kind of thing that it
acts on: `parosctl <thing> <action>`. `status` is the action for the health of each thing.

```
$ export PAROS_UNIVERSE=127.0.0.1:4501,127.0.0.1:4502

$ parosctl tenant create acme
Tenant acme created (51 ms)

$ parosctl journal create acme/default/orders
Journal acme/default/orders created on 5 nodes, survives the loss of 1 (48 ms)

$ parosctl journal write acme/default/orders hello
Journal acme/default/orders: 1 record written, position 0 (22 ms)

$ parosctl journal read acme/default/ordres
Error: journal acme/default/ordres does not exist
Did you mean acme/default/orders?
See all: parosctl journal list acme
```

Each command names the thing first, then what to do with it.

| Command | What it does |
| --- | --- |
| `cell init` | forms a cell from new nodes |
| `cell list` | the cells of the universe, with some addresses of each |
| `cell history` | what the cell decided, the last decision last: each role that changed its node and why (the node was lost: it gave no answer, or came back with an empty disk; or the cell evens out its nodes), each old acceptor that left its node, each node that joined, each new tenant, namespace and journal |
| `node list` | the nodes of a cell, and whether each one is in service |
| `tenant create`, `tenant list` | the tenants |
| `namespace create`, `namespace list` | the namespaces of a tenant |
| `journal create`, `journal list` | the journals of a tenant, or of one namespace (`journal list acme/billing`) |
| `journal write`, `journal read` | the records of a journal |
| `journal claim`, `journal release` | one writer for a journal, or everyone again |
| `universe status`, `cell status`, `node status`, `tenant status`, `namespace status`, `journal status` | the health of one thing |
| `completion` | prints the completion of a shell, as in `source <(parosctl completion bash)` |

`docs/demo.md` is a tour on a local cell.

## Status

The layout is the one of `fdbcli status`: the verdict and the problems, then titled
sections, then the details. Here node 2 of 5 is down:

```
$ parosctl cell status
The cell is available, but has issues.

Node 127.0.0.1:4502 is DOWN. Start it again.
3 journals are short: paros/cell-00000000000000ce/control, paros/cell-00000000000000ce/election, acme/default/orders.
Some writes are slow: a replica or an unbatcher of 3 journals is down.

Configuration:
  Acceptors per journal  - 4 (grid 2 x 2)
  Replicas per journal   - 3
  Spares per journal     - up to 2

Cell:
  Id                     - 00000000000000ce
  Universe               - 0000000000000a11
  Nodes                  - 5 (1 DOWN)
  Controller             - 127.0.0.1:4504
  Fault tolerance        - 0 nodes

Data:
  Journal health         - SHORT: a role is short of a task, until another node runs it
  Tenants                - 1, and paros
  Journals               - 1, and 2 of paros
  Records                - 3
  Fewest spares left     - 0

Node details:
  127.0.0.1:4501         (up; 3 journals; cpu 4%; disk 2%; 28.9 GB free)
  127.0.0.1:4502         (DOWN; 3 journals)
  127.0.0.1:4503         (up; 3 journals; cpu 3%; disk 2%; 28.9 GB free)
  127.0.0.1:4504         (up; 3 journals; controller; cpu 5%; disk 2%; 28.9 GB free)
  127.0.0.1:4505         (up; 3 journals; cpu 3%; disk 2%; 28.9 GB free)
```

`status` needs one node that answers, and no controller. The command ends as soon as each
node answered or is known to be dead and the journals answered, and in 10 seconds at most. A fact that it did not
read by then prints as `unknown`. A `--timeout` below 14 seconds makes it shorter. A node is
`DOWN` when the controller says so, or when nobody answers at its address and no controller
says that it is up: `parosctl` knows
that after about 4 seconds when the address refuses the connection, and after 7 to 14
seconds when it gives no sign at all. A node that neither answered nor is known to be dead shows `no
answer yet`, because it can be only slow. In JSON its state is `unknown`. A node that
answers is `up`, also when the controller does not hear it: then an issue names it,
because the network between the two can be cut. When no node answered in that time, the
cell is unavailable. A journal does not answer when all its nodes were asked for 2
seconds or more and no leader answered, which is longer than the election of a new one.
With less time, its state is `unknown`. The exit code is 0 when the thing that it asked
about is available, and 1 when it is not: a journal does not answer, a node is down, or
nobody could say.

`Fault tolerance` is how many nodes can stop, whichever they are, while the
weakest journal keeps a quorum of its acceptors, two replicas, and one task of each
other role. It does not count the spares: `Fewest spares left` says whether a
journal can replace a lost acceptor. `status` does not judge the controllers of a
journal: when one is down, another one acts. `Journal health` is the state of the
worst journal:

- `Healthy`: every acceptor, matchmaker, replica, proxy leader, batcher and unbatcher
  answers. A spare can be down: see `Fewest spares left`.
- `SHORT`: a replica, a proxy leader, a batcher or an unbatcher is down. These
  have no spare: the journal works with the others, and is whole when the
  node is back. A new node at the address takes their seats. Until
  then, `status` counts them as down, also when the new node runs a proxy leader,
  a batcher or an unbatcher already. `journal status` names the roles.
- `HEALING`: the journal changes its members, or must, or the state of a node is
  unknown.
- `STUCK`: the journal works, and it has no spare for a member that is
  down, or fewer than two replicas. Start a node that is down. One with an
  empty disk helps too: it takes the seats of the node that it replaces.
- `UNAVAILABLE`: too many tasks of one role are down or lost their store. Start the
  nodes that are down.

`journal status` asks each controller of the journal what it does. When one waits, a line
says for what, for which nodes, and since when: `The repair waits for a spare to replace the
acceptor of 10.0.0.4:4500, for 35 s.` `Controller details` gives the answer of each
controller. Each one decides alone, so two can wait for different things for a moment.

The load of a node is the one of its last 5 seconds: `cpu` is the CPU time of its
`parosd`, where 100% is one core, and `disk` is the part of the time in which its disk
was busy. `node status` gives more: `Run loop of parosd` is the part of the time in which `parosd` works, and
at 100% it can do no more. The controller keeps the last load of a node that no longer
answers, and `node status` prints it as `Load, when the controller last heard the node`. A number
that a node did not measure is absent, or `not measured`. No decision of paros uses these numbers.
`parosd --metrics` gives them over time to Prometheus.

## JSON

`--json` works on every command. A command prints one object, and `journal read`
prints one object on each line: none when it has no record to print. A record that is
no UTF-8 has `record_hex` in place of `record`. In `status`, `available` is `true`,
`false`, or `null` when nobody could say. `issues` is what is wrong: each issue has a `name`
that a script can match, and [`ISSUES.md`](ISSUES.md) lists the names. `tenant list` gives for each tenant its name
(`tenant`) and `used_by_paros`, which is `true` for the tenant of paros itself.
`namespace list` gives the same for each `namespace`, with `pinned`: `true` for the one that
holds the state of its cell and never moves. The `load` of a node has
`null` for a number that the node did not measure, and `is_old` is `true` when the controller no longer hears the node. `writer` of `journal status` is `everyone`,
`claimed`, or `paros` for a journal that only paros writes. Each of its `controllers` has
the `decision` (`steady`, `no_spare` and the other labels of the metric
`paros_journal_holding`), whether it `waits`, the nodes that the decision names (`acceptors`,
`matchmakers`) and its age in `seconds`: all `null` when the controller did not answer. `controllers` is
`null` when no node described the journal. An error is one object on stderr, with `code`, `message` and `hint`:

```
$ parosctl journal read acme/default/orders --json
{"position":0,"record":"hello"}
```

## The universe, the cell and the time

`--universe`, or the variable `PAROS_UNIVERSE`, takes nodes with commas between them. They can
be of any cell, and one that answers is enough: it gives the map that says which cell has a
namespace. A command on a name (`tenant`, `namespace` and `journal`) then
asks the nodes of that cell. `tenant list` shows only the tenants of the cell that answers:
today a universe has one cell. `cell list` reads the map: it names each cell and the
addresses that the map has of it, some of its nodes.

Five commands are about nodes and not about a name: `cell init`, `cell status`,
`cell history`, `node list` and `node status`. They have two more options. `--cell`, or `PAROS_CELL`, names nodes of the cell:
`cell init` needs it, and the others ask the nodes of `--universe` without it. `--cell-id`, or
`PAROS_CELL_ID`, is the id of the cell that `status` prints. It is not needed: with
it, the command never works with another cell. A command on a name does not read these
two variables.

`PAROS_TIMEOUT` stands for `--timeout`. A variable
`PAROS_*`, `PAROSD_*` or `PAROSCTL_*` that no program of paros reads is an error.

A command gives up after 30 seconds, or after `--timeout SECONDS`. The error
says what it knows: no node answered, or the nodes answer and the cell is
not ready, for example because it has no controller now. A second line says what
to do. After three seconds with no answer, the command says that it still waits.
The time that a slow reader of the output takes, such as `less`, does not count.

`cell init` forms the cell from the nodes that `--cell` names, and the operator
runs it one time. Name every node, four or more. When the command stops in the
middle, run it again with the same nodes: it goes on with the plan that it
gave.

## Write and read

A journal is always `tenant/namespace/journal`. A new tenant has the namespace `default`,
and `namespace create acme/billing` makes one more. Two namespaces can have a journal of
the same name.

The tenant `paros` holds the two journals that the cell keeps for itself: `control` and
`election`, in the namespace `cell-<id of the cell>`. Everyone can read them, and only paros
writes them.

`journal write` writes the records of its command line in one write: all of them, or none.
It prints the position of each one, and the first record of a journal is at
position 0. Two `journal write` at the same time both land. With no record on the
command line, each line of the input is a record:

```
$ parosctl journal write acme/default/orders < orders.txt
Journal acme/default/orders: 1024 records written, positions 2 to 1025 (31 ms)
Journal acme/default/orders: 282 records written, positions 1026 to 1307 (12 ms)

$ tail -f app.log | parosctl journal write acme/default/orders
```

The lines that are there at the same time go in one write, and each write prints
its line. When one fails, the lines before it say which records are in the
journal.

A new journal takes the records of everyone. A program can claim it, and then it
is the only one that writes: `journal write` ends with an error, and its records
are not there. `journal claim` takes the journal from the program that writes it,
and from everyone. A program that claims it later can write again. `journal release`
opens it to everyone again, for example when the program that claimed it is gone.
**Both stop a program that claimed the journal and still runs:** it is refused at
its next write. No `parosctl` command writes a claimed journal, also not for the
person who claimed it: `claim` is there to stop the writes. `journal status` says
who writes. When `claim` or `release` gets no
answer, look there first: a second run stops whoever claimed the journal since.

```
$ parosctl journal claim acme/default/orders
Journal acme/default/orders claimed (24 ms)
Writes are refused until: parosctl journal release acme/default/orders

$ parosctl journal write acme/default/orders no
Error: journal acme/default/orders is claimed: these records are not in it
Open it to everyone, and stop whoever claimed it: parosctl journal release acme/default/orders

$ parosctl journal release acme/default/orders
Journal acme/default/orders released, everyone can write it (25 ms)
```

When no answer comes, `write` says that the records can be there, now or later.
They can also be there when it says that the network failed. A `read` that
shows them ends the doubt. A `read` that does not show them proves nothing,
because a late copy can still land. So a second `write` of the same records can
put them there two times.

`journal read` prints the records that the journal has when the command starts, one on
each line. `--from POSITION` and `--limit COUNT` take a part. `--follow` goes on
and prints each new record, and it waits for a journal that does not answer. A
control character or a byte that is no UTF-8 is `\xNN`, and a backslash is `\\`,
in the way of `fdbcli`. So a file that goes through `write` and `read` comes back
the same only when it has none of them.

`write` of the input ends when a write has no answer after `--timeout`: the time
that the input takes does not count. `read --follow` needs a cell that answers when
it starts. After that it waits as long as it takes, and says when the journal goes
away and when it is back.

The program prints the answer on stdout. Every other text goes to stderr:
`Error:` and the reason, or a note, such as "has no records". The exit code is 1 for a
failure, and 2 for a wrong command line, also one that names no cell. The program
listens, because a journal sends its answers to the address of the client. It takes the address of this host on the network of the first node, and a free
port. `--listen` gives another one, for example behind a NAT.

The library holds everything but the process: `program::run` takes the
providers of moonpool from its caller, so a simulation runs the same program.
The tests of `crates/bin/parosd/tests/client/` run the commands under
moonpool-sim.

## Limits

- Everyone who reaches the cell can claim and release each journal: there is no
  access control.
- `read` ends with "the records below position N are gone" when the writer
  trims the journal while the command runs. Run it again.
- A line of a file from Windows keeps its `\r`, which `read` prints as `\x0d`.
- A `write` of the command line takes at most as many records as one write
  carries (1,024). The input has no limit of records, but one line fits in one
  write (10 MB).

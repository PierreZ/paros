# parosctl

The command line of a parosd cell. The output has the style of `fdbcli`.

```
$ parosctl --cell 10.0.1.1:4500,10.0.1.2:4500,10.0.1.3:4500,10.0.1.4:4500 init
Machines:
  10.0.1.1:4500          - ready
  10.0.1.2:4500          - ready
  10.0.1.3:4500          - ready
  10.0.1.4:4500          - ready

The cell is ready

$ parosctl --cell 10.0.1.1:4500 tenant create acme
The tenant `acme' has been created

$ parosctl --cell 10.0.1.1:4500 tenant list
  1. acme

$ parosctl --cell 10.0.1.1:4500 create acme/orders
The journal `acme/orders' has been created

$ parosctl --cell 10.0.1.1:4500 list acme
  1. acme/bills
  2. acme/orders

$ parosctl --cell 10.0.1.1:4500 show acme/orders
Journal `acme/orders':
  Tolerates              - 1 lost machine
  Acceptor grid (2 x 2)  - row 1: 10.0.1.1:4500, 10.0.1.2:4500
                           row 2: 10.0.1.3:4500, 10.0.1.4:4500
  Spare nodes            - none
  Matchmakers            - 10.0.1.1:4500, 10.0.1.2:4500, 10.0.1.3:4500
  Spare matchmakers      - 10.0.1.4:4500
  Controllers            - 10.0.1.1:4500, 10.0.1.2:4500, 10.0.1.3:4500
  Replicas               - 10.0.1.4:4500, 10.0.1.3:4500, 10.0.1.2:4500
  Proxy leaders          - 10.0.1.1:4500, 10.0.1.4:4500, 10.0.1.2:4500
  Batchers               - 10.0.1.1:4500, 10.0.1.3:4500, 10.0.1.4:4500
  Unbatchers             - 10.0.1.1:4500, 10.0.1.2:4500, 10.0.1.3:4500

By machine:
  10.0.1.1:4500          - node, matchmaker, controller, proxy leader, batcher, unbatcher
  10.0.1.2:4500          - node, matchmaker, controller, replica, proxy leader, unbatcher
  10.0.1.3:4500          - node, matchmaker, controller, replica, batcher, unbatcher
  10.0.1.4:4500          - node, spare matchmaker, replica, proxy leader, batcher (does not answer)

The cell booked these machines when it created the journal.
`parosctl status details' prints the nodes that are its members now.

$ parosctl --cell 10.0.1.1:4500 write acme/orders first second
Committed (positions 0 to 1)

$ parosctl --cell 10.0.1.1:4500 read acme/orders
first
second

$ parosctl --cell 10.0.1.1:4500 read acme/orders --from 1
second

$ parosctl --cell 10.0.2.1:4500 status        # another cell, of five machines
Configuration:
  Members per journal    - 4 (grid 2 x 2)
  Spares per journal     - up to 2

Cell:
  Machines               - 5 (1 does not answer)
  Controller             - 10.0.2.3:4500
  Fault tolerance        - 0 machines

Journals:
  Tenants                - 1
  Count                  - 1
  Health                 - Short (3 journals have a task that is down, until its machine is back with its disk)
  Fewest spares left     - 0

The cell is available. 1 journal has a replica or an unbatcher that is down: some writes are slow. 1 machine needs attention:
  10.0.2.4:4500 does not answer
```

`status` needs one machine that answers, and no controller. A fact that it could
not read prints as `unknown`. `status details` adds one line for each machine
and one for each journal. The command ends in 12 seconds at most: what it did
not read by then prints as `unknown`. With a `--timeout` below 12 seconds, the
command can end with the error of the timeout and print no fact.

`Health` is the state of the worst journal, and the fault tolerance is the one of
the weakest:

- `Healthy`: every member, replica, proxy leader, batcher and unbatcher answers. A
  spare can be down: see `Fewest spares left`.
- `Short`: a replica, a proxy leader, a batcher or an unbatcher is down. These
  have no spare: the journal works with the others, and is whole when the
  machine is back with its disk. A new machine at the address does not run them
  yet. `status details` names the roles.
- `Healing`: the journal changes its members, or must, or the state of a machine is
  unknown.
- `Cannot heal`: the journal works, and it has no spare for a member that is
  down, or fewer than two replicas. Start a machine that is down
  and still has its disk.
- `Unavailable`: too many tasks of one role are down. Start the machines.

`show` asks each machine of the journal who it is. One with no mark answers, and
is the one that the cell booked. `(new machine, not registered)` has the address
of a machine that lost its disk, and runs none of these roles. `(unknown)`
answers and does not say who it is. A machine that does not answer adds 2
seconds: with a `--timeout` of a few seconds, the command can end with the error
of the timeout.

`--cell` takes several machines with commas between them. The variable
`PAROS_CELL` stands for it.

A command gives up after 30 seconds, or after `--timeout SECONDS`. The error
says what it knows: no machine answered, or the machines answer and the cell is
not ready, for example because it has no controller now.

`init` forms the cell from the machines that `--cell` names, and the operator
runs it one time. Name every machine, four or more. When the command stops in the
middle, run it again with the same machines: it goes on with the plan that it
gave.

A journal is always `tenant/journal`.

`write` writes its records in one write: all of them, or none. It prints the
position of each one, and the first record of a journal is at position 0. **It
takes the place of the writer of the journal.** A program that wrote the
journal before is refused at its next write. When two `write` run at the same
time, one can say that another program took the journal: its records are then
not there.

When no answer comes, `write` says that the records can be there, now or later.
They can also be there when it says that the network failed. A `read` that
shows them ends the doubt. A `read` that does not show them proves nothing
until another `write` took the journal, because a late copy can still land. So
a second `write` of the same records can put them there two times.

`read` prints the records that the journal has when the command starts, one on
each line. A byte that is not printable ASCII is `\xNN`, and a backslash is
`\\`, as in `fdbcli`.

The program prints the text on stdout, or `ERROR:` and the reason on stderr with
code 1. It listens, because a journal sends its answers to the address of the
client: with machines on other hosts, give `--listen` an address of this host
that they can call. The default is a free port of `127.0.0.1`.

The library holds everything but the process: `program::run` takes the
providers of moonpool from its caller, so a simulation runs the same program.
The tests of `crates/bin/parosd/tests/client/` run the commands under
moonpool-sim.

## Limits

- `show` prints what the cell booked at the birth of the journal, and which of
  these machines answer now. It does not know which spares replaced a member,
  nor whether each role of a machine runs.
- `write` takes the place of the writer before it looks at the size: records
  that do not fit in one write are refused, and the old writer lost its place.
- `read` ends with "the records below position N are gone" when the writer
  trims the journal while the command runs. Run it again.
- `write` takes its records from the command line, as text, and at most as many
  as one write carries. `read` keeps the whole answer in memory before it
  prints it.
- `status` reads the members in force of a journal, and the two journals of the
  cell from the plan. It does not know the spares that replace a lost machine
  (#1912, new spares).
- `status` prints no metrics.

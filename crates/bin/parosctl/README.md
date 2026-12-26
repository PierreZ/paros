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
  Writer                 - everyone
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

The grid and the matchmakers are the first ones of the journal. A machine that lost its
disk and joined again is also a spare here. `parosctl status details' prints the nodes
that are its members now.

$ parosctl --cell 10.0.1.1:4500 write acme/orders first second
Committed (positions 0 to 1)

$ parosctl --cell 10.0.1.1:4500 read acme/orders
first
second

$ parosctl --cell 10.0.1.1:4500 read acme/orders --from 1
second

$ parosctl --cell 10.0.1.1:4500 claim acme/orders
The journal `acme/orders' is claimed. `parosctl release acme/orders' opens it to everyone

$ parosctl --cell 10.0.1.1:4500 release acme/orders
Everyone can write the journal `acme/orders'

$ parosctl --cell 10.0.2.1:4500 status        # another cell, of five machines
Configuration:
  Members per journal    - 4 (grid 2 x 2)
  Spares per journal     - up to 2

Cell:
  Id                     - 00000000000000ce
  Universe               - 0000000000000a11
  Machines               - 5 (1 does not answer)
  Controller             - 10.0.2.3:4500
  Fault tolerance        - 0 machines

Journals:
  Tenants                - 1
  Count                  - 1, and 2 of the cell
  Health                 - Short (3 journals have a task that is down, and no spare for it)
  Fewest spares left     - 0

The cell is available. 3 journals have a replica or an unbatcher that is down: some writes are slow. 1 machine needs attention:
  10.0.2.4:4500 does not answer
```

`status` needs one machine that answers, and no controller. A fact that it could
not read prints as `unknown`. `status details` adds one line for each machine
and one for each journal. The command ends in 12 seconds at most: what it did
not read by then prints as `unknown`. With a `--timeout` below 12 seconds, the
command can end with the error of the timeout and print no fact. The exit code is
0 when the last sentences begin with `The cell is available`, and 1 when they do not:
a journal does not answer, or nobody could say.

The fault tolerance is how many machines can stop, whichever they are, while the
weakest journal keeps a quorum of its members, two replicas, and one task of each
other role. It does not count the spares: `Fewest spares left` says whether a
journal can replace a lost member. `status` does not judge the controllers of a journal: when one is down, another one acts. `Health` is
the state of the worst journal:

- `Healthy`: every member, replica, proxy leader, batcher and unbatcher answers. A
  spare can be down: see `Fewest spares left`.
- `Short`: a replica, a proxy leader, a batcher or an unbatcher is down. These
  have no spare: the journal works with the others, and is whole when the
  machine is back. A new machine at the address takes their seats. Until
  then, `status` counts them as down, also when the new machine runs a proxy leader,
  a batcher or an unbatcher already. `status details` names the roles.
- `Healing`: the journal changes its members, or must, or the state of a machine is
  unknown.
- `Cannot heal`: the journal works, and it has no spare for a member that is
  down, or fewer than two replicas. Start a machine that is down. One with an
  empty disk helps too: it takes the seats of the machine that it replaces.
- `Unavailable`: too many tasks of one role are down. Start the machines.

When journals have no spare left and no silent machine holds one, or when too few
machines answer for a new journal, a sentence at the end says so. `status details`
has no line for a disk that was lost when another machine has the address.

`show` asks each machine of the journal who it is. One with no mark answers, and
is the one that the cell booked. `(new machine, not registered)` has the address
of a machine that lost its disk. It runs the proxy leaders, the batchers and the
unbatchers of the list, and none of the other roles. `(unknown)`
answers and does not say who it is. A machine that does not answer adds 2
seconds: with a `--timeout` of a few seconds, the command can end with the error
of the timeout.

`--cell` takes several machines with commas between them. The variable
`PAROS_CELL` stands for it, and `PAROS_TIMEOUT` for `--timeout`. `--cell-id`, or
`PAROS_CELL_ID`, is the id of the cell that `status` prints. It is not needed: with
it, a command never works with another cell. A variable
`PAROS_*`, `PAROSD_*` or `PAROSCTL_*` that no program of paros reads is an error.

A command gives up after 30 seconds, or after `--timeout SECONDS`. The error
says what it knows: no machine answered, or the machines answer and the cell is
not ready, for example because it has no controller now. A second line says what
to do. After three seconds with no answer, the command says that it still waits.
The time that a slow reader of the output takes, such as `less`, does not count.

`init` forms the cell from the machines that `--cell` names, and the operator
runs it one time. Name every machine, four or more. When the command stops in the
middle, run it again with the same machines: it goes on with the plan that it
gave.

A journal is always `tenant/journal`.

`write` writes the records of its command line in one write: all of them, or none.
It prints the position of each one, and the first record of a journal is at
position 0. Two `write` at the same time both land. With no record on the command
line, each line of the input is a record:

```
$ parosctl write acme/orders < orders.txt
Committed (positions 2 to 1025)
Committed (positions 1026 to 1307)

$ tail -f app.log | parosctl write acme/orders
```

The lines that are there at the same time go in one write, and each write prints
its line. When one fails, the lines of `Committed` say which records are in the
journal.

A new journal takes the records of everyone. A program can claim it, and then it
is the only one that writes: `write` ends with an error, and its records are not
there. `claim` takes the journal from the program that writes it, and from
everyone. A program that claims it later can write again. `release` opens it to
everyone again, for example when the program that claimed it is gone. **Both stop
a program that claimed the journal and still runs:** it is refused at its next
write. `show` says whether a journal is claimed. No command writes a claimed
journal. When `claim` or `release` gets no answer, look at `show` first: a second
run stops whoever claimed the journal since.

When no answer comes, `write` says that the records can be there, now or later.
They can also be there when it says that the network failed. A `read` that
shows them ends the doubt. A `read` that does not show them proves nothing,
because a late copy can still land. So a second `write` of the same records can
put them there two times.

`read` prints the records that the journal has when the command starts, one on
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
`ERROR:` and the reason, with code 1, or a note, such as "has no records". It listens, because a journal sends its answers to the address of the client. It
takes the address of this host on the network of the first machine, and a free
port. `--listen` gives another one, for example behind a NAT.

The library holds everything but the process: `program::run` takes the
providers of moonpool from its caller, so a simulation runs the same program.
The tests of `crates/bin/parosd/tests/client/` run the commands under
moonpool-sim.

## Limits

- `show` prints what the cell booked at the birth of the journal, and which of
  these machines answer now. It does not know which spares replaced a member,
  nor whether each role of a machine runs.
- `show` waits at most three seconds for the journal, and less with a short
  `--timeout`. Then its writer prints as `unknown`.
- Everyone who reaches the cell can claim and release each journal: there is no
  access control.
- `read` ends with "the records below position N are gone" when the writer
  trims the journal while the command runs. Run it again.
- A line of a file from Windows keeps its `\r`, which `read` prints as `\x0d`.
- A `write` of the command line takes at most as many records as one write
  carries (1,024). The input has no limit of records, but one line fits in one
  write (10 MB).
- `status` prints no metrics.

# A cell on one machine

Five `parosd` processes on your machine form a cell. You create a journal, write
to it, then kill processes and see that no record is lost. You need Nix and a
clone of `main`.

```sh
nix run .#cell
```

This builds the two programs, starts five machines, forms the cell, and opens a
shell. The first build takes some minutes, a start about five seconds. The shell
has two commands:

- `parosctl` is the command line of paros. It works on each cell.
- `cell` starts, stops and breaks the machines of this local cell. It is
  `scripts/cell.sh`, and `cell help` lists what it does.

The cell runs on when you leave the shell. `nix run .#cell` opens another one,
and it takes a new build to the machines. Linux x86_64 is tested. macOS is not.

## Write and read a journal

```sh
parosctl tenant create acme              # The tenant `acme' has been created
parosctl create acme/orders              # The journal `acme/orders' has been created
parosctl write acme/orders hello         # Committed (position 0)
parosctl read acme/orders                # hello
parosctl show acme/orders                # the machines of each role
parosctl status                          # The cell is available.
```

`status` names the machine that is the controller of the cell, and `show` gives
the machines of the journal.

`write` also takes each line of a file or a pipe, and `read --follow` prints each
new record. Open a second shell (`nix run .#cell`) and leave this one running while
you do the next steps:

```sh
parosctl read acme/orders --follow       # every record, until Ctrl-C
```

## Kill one machine

```sh
cell kill 2                              # Machine 2 (127.0.0.1:4502) is dead
parosctl status                          # 127.0.0.1:4502 does not answer
parosctl show acme/orders                # 4502 does not answer, and its roles
parosctl write acme/orders "one machine is dead"
parosctl read acme/orders
cell start 2
parosctl status                          # The cell is available.
```

The write and the read work: the four nodes of the journal are a grid of two
rows and two columns, and it goes on without any one of them. `status`
needs two to four seconds when a machine is silent. After some seconds the journals
that had a member on it use a spare, and `status` says `Healthy` again.

`cell pause 2` is another fault: the process is there, and it does not answer.
`cell resume 2` ends it.

## Kill the controller

```sh
cell kill controller
parosctl create acme/bills               # The journal `acme/bills' has been created
parosctl status                          # another controller
parosctl write acme/orders "the controller is dead"
parosctl read acme/orders
cell start all
```

Another machine takes its place in ten to fifteen seconds, and `create` waits for
it. Until then `status` names the dead one, or none. Writes and reads do not need
the controller.

## Lose a disk

A machine that lost its disk joins again as a new machine:

```sh
cell wipe 4                              # its directory is gone, and it starts again
parosctl status                          # Health - Healthy
parosctl create acme/refunds             # The journal `acme/refunds' has been created
parosctl write acme/refunds "on a new disk"
parosctl read acme/orders                # every record
```

The controller takes the new machine in a few seconds, and new journals can use
it. The journals that the machine had move to their spares. When the machine was
the controller, all this takes ten to fifteen seconds more.

In a cell of five machines a journal has one spare node, and this step used it.
**Do not wipe a second machine.** Two at once can delete the records of a journal
for ever. When the journals healed from the first one, they go on with three nodes
after the second, and `parosctl status` says `Cannot heal`.

## Kill all five

```sh
cell kill all
cell start all
parosctl read acme/orders                # every record
parosctl status                          # The cell is available.
```

For the first ten to fifteen seconds, `status` can also say that no controller
answers: the journals work, and a `create` waits.

## Look at the machines

```sh
cell ps                                  # process, CPU, memory and disk
cell logs 1                              # the log of machine 1, until Ctrl-C
```

`PAROSD_LOG=debug cell restart 1` gives more lines.

## Stop

```sh
cell down                                # the records stay
cell clean                               # the records are deleted
```

After `cell down`, `nix run .#cell` starts the same cell again. Its files are in
`.cell`, in the clone.

## Without the shell

`nix run .#cell -- up` starts the cell and opens no shell, and
`nix run .#cell -- down` stops it: each command of `cell` works so. `CELL_DIR` and
`CELL_PORT` give a second cell beside the first
(`CELL_DIR=/tmp/other CELL_PORT=4600`).

A cell does not need this script. A machine is one process:

```
parosd --listen 127.0.0.1:4501 --data ./cell/1
```

It ends with code 75 when its disk or its network failed, and whoever runs it then
starts it again. `parosctl init` forms the cell one time. The README of `parosd`
(`crates/bin/parosd/README.md`) has the flags and the codes.

`scripts/demo-cell.sh` is the test of the two programs in CI. It runs each
`parosctl` command of this page and checks what it prints.

## Not yet

- An old journal does not get its spares back after a machine lost its
  directory ([#1912](https://github.com/PierreZ/paros/issues/1912)). In a
  cell of five machines it has one spare node, so it does not survive the loss of
  many directories, one after the other.
- The journal has no separate replicas yet
  ([#1987](https://github.com/PierreZ/paros/issues/1987)).

## Limits

- `127.0.0.1` only: there is no TLS and no credential.
- Another version of paros can need an empty cell: `cell clean`.
- `parosctl write` takes the writer place of the journal: a program that wrote
  it before is refused at its next write.
- When nobody calls it, a `parosd` holds 35 to 60 open files, uses up to 6 %
  of one core, and writes 100 to 250 kB/s to its disk.

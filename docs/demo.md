# A cell on one machine

Five machines on your host form a cell. You create a journal, write to it, then
break machines and see that no record is lost. You need Linux, Nix, Docker and a
clone of `main`.

```sh
nix run .#compose
```

This builds the image with nix, starts the containers of `compose.yaml`, waits
until the cell is available, and opens a shell on the network of the cell. The
first build takes some minutes. The first start takes about five seconds, and a
start on existing disks about twenty-five. Leave the shell with Ctrl-D: the cell runs
on, and `docker compose exec shell bash` opens one more shell.

The same command after a change of the code takes the new build to the machines.
It starts every machine that is down, and a new build ends the open shells.

Type the `parosctl` commands of this page in that shell, and the `docker compose`
commands in a second terminal, in the clone.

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
the machines of the journal. Machine 2 is the container `parosd2`, at the address
10.213.45.12.

`write` also takes each line of its input as a record. For a file of your host:

```sh
docker compose exec -T shell parosctl write acme/orders < README.md
```

`read --follow` prints each new record. Open one more shell and leave this one
running while you do the next steps:

```sh
parosctl read acme/orders --follow       # every record, until Ctrl-C
```

Everyone writes a new journal: two `write` from two terminals both land. A
program can claim the journal to be its only writer. `claim` does the same by hand:

```sh
parosctl claim acme/orders               # `write' is refused until `release'
parosctl write acme/orders no            # ERROR: the journal `acme/orders' is claimed
parosctl release acme/orders             # Everyone can write the journal `acme/orders'
```

## Kill one machine

```sh
docker compose kill parosd2
```

```sh
parosctl status                          # 10.213.45.12:4500 does not answer
parosctl show acme/orders                # 10.213.45.12 does not answer, and its roles
parosctl write acme/orders "one machine is dead"
parosctl read acme/orders
```

The write and the read work: the four nodes of the journal are a grid of two
rows and two columns, and it goes on without any one of them. `status`
needs two to four seconds when one machine is silent, and up to ten with more. Then the journal can be
`Short`: a replica, a proxy leader, a batcher or an unbatcher was on that machine,
and it has no spare. `parosctl status details` names the roles. While a replica or
an unbatcher is down, about every second `parosctl write` takes half a second more,
or one second, and none is lost ([#2090](https://github.com/PierreZ/paros/issues/2090)).
`docker compose start parosd2` brings the machine back, and `status` says
`Healthy` again.

## Break it in other ways

| Fault | Command | Its end |
|---|---|---|
| a crash | `docker compose kill parosd2` | `docker compose start parosd2` |
| a frozen machine | `docker compose pause parosd2` | `docker compose unpause parosd2` |
| a cut of the network | `docker compose exec parosd2 ip link set eth0 down` | the same with `up` |

`status` can say of a frozen machine "it is not known if … answers": it asked the
machine, and the time was over first.

Break one machine at a time to see the cell heal. With two broken at once, a
journal can stop until one is back, and it loses no record.

## Kill the controller

`parosctl status` names it. Kill its container, then:

```sh
parosctl create acme/bills               # The journal `acme/bills' has been created
parosctl status                          # another controller
parosctl write acme/orders "the controller is dead"
```

Another machine takes its place in about twenty seconds. `create` waits for it, and
says how long it still waits at most. Until then `status` names the dead one, or none. Writes and reads do not need
the controller. Start the machine again with `docker compose start` and its name.

## Lose a disk

A machine whose disk is empty joins again as a new machine. In the second
terminal, then in the shell:

```sh
nix run .#compose -- wipe 4
```

```sh
parosctl status                          # Healing or Short, then Healthy
parosctl create acme/refunds             # The journal `acme/refunds' has been created
parosctl write acme/refunds "on a new disk"
parosctl read acme/orders                # every record
```

Just after the wipe, `status` can also say for some seconds that the state of a
journal is unknown. The controller takes the new machine in a few seconds, and new journals can use
it. The journals that the machine had move to their spares, and the new machine
becomes a spare of them. It also takes the replicas, the proxy leaders, the
batchers and the unbatchers of the lost one, and `Short` ends with that. When the
machine was the controller, all this takes about twenty seconds more.

So you can wipe every machine, one after the other. **Wipe one machine at a
time, and only when `parosctl status` says `Healthy`.** Two at once can delete the
records of a journal for ever, so `wipe` refuses
before that (`--force` does it anyway). In a cell of five machines a journal has one
spare node, and `status` shows it.

## Kill all five

`docker compose kill` ends every container, the one of your shell too.
`nix run .#compose` starts them again on the same disks, in about twenty-five seconds:

```sh
parosctl read acme/orders                # every record
parosctl status                          # The cell is available.
```

## Look, stop, delete

- `docker compose logs -f parosd1`: the log of machine 1.
  `PAROSD_LOG=debug docker compose up -d` gives more lines. It starts every
  machine again and ends the open shells.
- `docker stats`: the CPU and the memory of each machine.
  The memory grows with each write, and a restart does not free it: a write of one short
  record costs a machine about 1 kB. Many records in one command cost far less for each
  record, because they share their writes.
- `http://10.213.45.11:5500/metrics`, to `10.213.45.15`: the numbers of each machine
  for a Prometheus server on this host (on Linux: Docker on macOS does not give the
  host these addresses). `paros_cell_controller` is 1 on one machine,
  `paros_cell_machines` says there how many answer, and the rate of
  `paros_store_write_time_seconds_total` over the one of `paros_store_writes_total` is
  the time of a disk write.
- `docker compose stop`: the cell stops, and the records stay.
- `docker compose down -v`: the cell and its records are deleted.

## With no Docker

`nix run .#cell` runs the five machines as processes of your host, at 127.0.0.1,
with ports 4501 to 4505, and their numbers at 5501 to 5505. It builds with cargo, so a small change of the code runs
sooner, and it is the one for work on paros itself. Its shell has `parosctl` and
`cell`:

```sh
cell kill 2                              # start, stop, restart, pause, resume, wipe
cell kill controller
cell ps                                  # process, CPU, memory and disk
cell logs 1
cell metrics controller                  # its numbers, as Prometheus reads them
cell down                                # the records stay
cell clean                               # the records are deleted
```

`cell help` lists everything. `nix run .#cell -- up` opens no shell. `CELL_DIR` and
`CELL_PORT` give a second cell beside the first
(`CELL_DIR=/tmp/other CELL_PORT=4600`).

A machine is one process, and a cell needs neither of these scripts. `cargo build
--release` puts the programs in `target/release`: add it to your
`PATH`. Start one `parosd` for each
machine, at least four, each with its own port and directory, then form the cell
with the addresses of all of them:

```
parosd --listen 127.0.0.1:4501 --data ./cell/1
parosctl --cell 127.0.0.1:4501,127.0.0.1:4502,127.0.0.1:4503,127.0.0.1:4504 init
```

A `parosd` ends with code 75 when its disk or its network failed, and whoever runs it then
starts it again. `parosctl init` is needed one time only. The README of `parosd`
(`crates/bin/parosd/README.md`) has the flags and the codes.

`scripts/demo-compose.sh` does this tour by itself, on a cell of its own that it
deletes at the end. `scripts/demo-cell.sh` does it on processes, with no frozen
machine and no cut of the network, and CI runs that one. Both run each `parosctl` command of this page and check what it prints.

## Use a journal from Rust

The crate `paros-client` is what `parosctl` uses: a program creates, lists, writes
and reads journals with it. `crates/bin/parosd/examples/cell.rs` is a program that
uses a cell of five machines, on a simulated network.

## The roles in `show` and `status`

These are the roles of the Compartmentalized Paxos and Matchmaker Paxos papers, and
the controller of paros.

- **Node** (acceptor): it votes, keeps the records and serves the reads. The
  nodes are the grid.
- **Matchmaker**: it remembers which nodes a journal has used, so nodes can change.
- **Batcher**: it puts several writes in one round of votes.
- **Proxy leader**: it sends the rounds of the leader to the nodes and counts
  their votes.
- **Replica**: it applies the records in order, and gives the result of each write.
- **Unbatcher**: it gives each writer its own answer.
- **Controller**: the one of the cell, in `status`, gives machines to journals. The
  ones of a journal, in `show`, move that journal from a lost machine to a spare.

## What the machines need from the host

`parosd` runs on `io_uring`, and on nothing else on Linux. The default seccomp profile
of Docker blocks its three calls, so `compose.yaml` gives each machine the profile
`compose.seccomp.json`: the default one, and these calls. Where `io_uring` is not
allowed, `parosd` ends at once with code 70 and says what to allow.

## Limits

- No command deletes a journal, a tenant or old records.
- There is no TLS and no credential: who reaches a machine can do everything.
- Linux x86_64 is tested. `nix run .#cell` can work on macOS, which is not tested.
  The image builds on Linux only.
- Another version of paros can need an empty cell: `docker compose down -v`, or
  `cell clean`.
- Everyone who reaches the cell can claim and release each journal.
- When nobody calls it, a `parosd` holds 35 to 60 open files, uses up to 8 %
  of one core, and writes 100 to 300 kB/s to its disk
  ([#2086](https://github.com/PierreZ/paros/issues/2086)).

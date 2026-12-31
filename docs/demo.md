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
parosctl tenant create acme                      # Tenant acme created
parosctl journal create acme/default/orders      # Journal acme/default/orders created on 5 nodes
parosctl journal write acme/default/orders hello # Journal acme/default/orders: 1 record written, position 0
parosctl journal read acme/default/orders        # hello
parosctl journal status acme/default/orders      # its health, and the nodes of each role
parosctl cell status                             # The cell is available.
```

The tenant `acme` has the namespace `default` from its start. A namespace holds journals,
and a tenant can have more of them:

```sh
parosctl namespace create acme/billing      # Namespace acme/billing created
parosctl namespace list acme                # acme/billing and acme/default
parosctl journal create acme/billing/orders # another journal than acme/default/orders
parosctl namespace status acme/billing      # the health of its journals
```

A command is a thing and what to do with it: `parosctl journal create`. Each thing has
`status`, a question on its health: `universe`, `cell`, `node`, `tenant`, `namespace` and
`journal`, with the layout of `status` in `fdbcli`. `list` gives the things of each kind:

```sh
parosctl cell list                 # each cell of the universe
parosctl cell history              # what the cell decided: each role that moved, and why
parosctl node list                 # the nodes of the cell, and if each is in service
parosctl tenant list               # acme, and paros, the tenant of paros itself
parosctl journal list acme         # acme/billing/orders and acme/default/orders
parosctl journal list acme/billing # acme/billing/orders only
```

`parosctl` alone lists the things, and `parosctl journal` the commands of one. With `--json`,
each command prints JSON for a script, its errors too. `crates/bin/parosctl/ISSUES.md` lists
the names of the problems that `status` can find.

A machine of the cell is a node. `cell status` lists the nodes with their state and names
the controller of the cell. Node 2 is the container `parosd2`, at the address
10.213.45.12.

`journal write` also takes each line of its input as a record. For a file of your host:

```sh
docker compose exec -T shell parosctl journal write acme/default/orders < README.md
```

`journal read --follow` prints each new record. Open one more shell and leave this one
running while you do the next steps:

```sh
parosctl journal read acme/default/orders --follow # every record, until Ctrl-C
```

Everyone writes a new journal: two `journal write` from two terminals both land. A
program can claim the journal to be its only writer. `journal claim` stops the writes by
hand: `journal write` is refused until a release.

```sh
parosctl journal claim acme/default/orders    # Journal acme/default/orders claimed
parosctl journal write acme/default/orders no # Error: journal acme/default/orders is claimed
parosctl journal release acme/default/orders  # Journal acme/default/orders released, everyone can write it
```

## Kill one node

```sh
docker compose kill parosd2
```

```sh
parosctl cell status                        # 10.213.45.12:4500 is DOWN
parosctl journal status acme/default/orders # the roles that are on it
parosctl journal write acme/default/orders "one node is dead"
parosctl journal read acme/default/orders
```

The write and the read work: the four acceptors of the journal are a grid of two
rows and two columns, and it goes on without any one of them. `status`
needs a few seconds when a node is down, and 10 at most. Just after the stop, the node can
show `no answer yet`. Then the
journal can be `SHORT`: a replica, a proxy leader, a batcher or an unbatcher was on
that node. After about 15 seconds the cell gives the last three to other nodes. A replica
holds data, so it moves only when its node is dead for 60 seconds. While a replica is down, about every
second `parosctl journal write` takes half a second more, or one second, and none is
lost ([#2090](https://github.com/PierreZ/paros/issues/2090)).
`docker compose start parosd2` brings the node back, and `cell status` says
`Healthy` again. After 60 seconds of answers the cell gives that node its part of the proxy leaders,
batchers, unbatchers and journal controllers again. `parosctl cell history` says which role went where, and why.

## Break it in other ways

| Fault | Command | Its end |
|---|---|---|
| a crash | `docker compose kill parosd2` | `docker compose start parosd2` |
| a frozen node | `docker compose pause parosd2` | `docker compose unpause parosd2` |
| a cut of the network | `docker compose exec parosd2 ip link set eth0 down` | the same with `up` |

`cell status` can say of a frozen node, or of one with its network cut, that it gave `no answer
yet`. It is known to be dead after 7 to 14 seconds, and `status` takes 10 at most.

Break one node at a time to see the cell heal. With two broken at once, a
journal can stop until one is back, and it loses no record.

## Kill the controller

`parosctl cell status` names it. Kill its container with `docker compose kill parosdN`, where
`N` is the number of its node, then:

```sh
parosctl journal create acme/default/bills # Journal acme/default/bills created
parosctl cell status                       # another controller
parosctl journal write acme/default/orders "the controller is dead"
```

Another node takes its place in about twenty seconds. `journal create` waits for it, and
says how long it still waits at most. Until then `cell status` names the dead one, or none. Writes and reads do not need
the controller. Start the node again with `docker compose start` and its name.

## Lose a disk

A node whose disk is empty joins again as a new node. In the second
terminal, then in the shell:

```sh
nix run .#compose -- wipe 4
```

```sh
parosctl cell status                         # HEALING or SHORT, then Healthy
parosctl journal create acme/default/refunds # Journal acme/default/refunds created
parosctl journal write acme/default/refunds "on a new disk"
parosctl journal read acme/default/orders    # every record
```

Just after the wipe, `cell status` can also say for some seconds that the state of a
journal is unknown. The controller takes the new node in a few seconds, and new journals can use
it. The journals that the node had move to their spares, and the new node
becomes a spare of them. It also takes the replicas, the proxy leaders, the
batchers and the unbatchers of the lost one, and `SHORT` ends with that. When the
node was the controller, all this takes about twenty seconds more.

So you can wipe every node, one after the other. **Wipe one node at a
time, and only when `parosctl cell status` says `Healthy`.** Two at once can delete the
records of a journal for ever, so `wipe` refuses
before that (`--force` does it anyway). In a cell of five nodes a journal has one
spare acceptor, and `journal status` shows it.

## Kill all five

`docker compose kill` ends every container, the one of your shell too.
`nix run .#compose` starts them again on the same disks, in about twenty-five seconds:

```sh
parosctl journal read acme/default/orders # every record
parosctl cell status                      # The cell is available.
```

## Look, stop, delete

- `docker compose logs -f parosd1`: the log of node 1.
  `PAROSD_LOG=debug docker compose up -d` gives more lines. It starts every
  node again and ends the open shells.
- `docker stats`: the CPU and the memory of each node.
  A node keeps the newest records of a journal in memory (8 MiB for each role that holds
  them) and reads the older ones from its disk. Each older write still costs a node about
  0.12 kB, for its place in the journal, and each `parosctl` that wrote costs about 0.5 kB,
  because a node never forgets a client. Many records in one command cost far less for each
  record, because they share both.
- `http://10.213.45.11:5500/metrics`, to `10.213.45.15`: the numbers of each machine
  for a Prometheus server on this host (on Linux: Docker on macOS does not give the
  host these addresses). `paros_cell_controller` is 1 on one machine,
  `paros_cell_machines` says there how many answer, and the rate of
  `paros_store_write_time_seconds_total` over the one of `paros_store_writes_total` is
  the time of a disk write.
- `docker compose --profile metrics up -d`: a Prometheus server that reads all five, at
  <http://127.0.0.1:9090>. Its page *Alerts* has the alerts of `monitoring/alerts.yml`,
  and each one says what to do. Stop a node: `ParosMachineDown` fires after a
  minute. When `Journal health` in `cell status` goes from `HEALING` to `SHORT` or
  `Healthy`, stop another one: no spare is left, and `ParosJournalCannotHeal` fires
  after five minutes.
- `docker compose stop`: the cell stops, and the records stay.
- `docker compose down -v`: the cell and its records are deleted.

With Prometheus, put `--profile metrics` in these two commands also, as in
`docker compose --profile metrics down -v`. Without it, Prometheus runs on.

## With no Docker

`nix run .#cell` runs the five nodes as processes of your host, at 127.0.0.1,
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

A node is one process, and a cell needs neither of these scripts. `cargo build
--release` puts the programs in `target/release`: add it to your
`PATH`. Start one `parosd` for each
node, at least four, each with its own port and directory, then form the cell
with the addresses of all of them:

```
parosd --listen 127.0.0.1:4501 --data ./cell/1
parosctl cell init --cell 127.0.0.1:4501,127.0.0.1:4502,127.0.0.1:4503,127.0.0.1:4504
export PAROS_UNIVERSE=127.0.0.1:4501,127.0.0.1:4502
```

Every other command of `parosctl` asks the nodes of `PAROS_UNIVERSE`. One that answers is
enough: it says where the other nodes are.

A `parosd` ends with code 75 when its disk or its network failed, and whoever runs it then
starts it again. `parosctl cell init` is needed one time only. The README of `parosd`
(`crates/bin/parosd/README.md`) has the flags and the codes.

`scripts/demo-compose.sh` does this tour by itself, on a cell of its own that it
deletes at the end. `scripts/demo-cell.sh` does it on processes, with no frozen
node and no cut of the network, and CI runs that one. Both run each `parosctl` command of this page and check what it prints.

## Use a journal from Rust

The crate `paros-client` is what `parosctl` uses: a program creates, lists, writes
and reads journals with it. `crates/bin/parosd/examples/cell.rs` is a program that
uses a cell of five nodes, on a simulated network.

## The roles in `journal status`

These are the roles of the Compartmentalized Paxos and Matchmaker Paxos papers, and
the controller of paros.

- **Acceptor**: it votes, keeps the records and serves the reads. The
  acceptors are the grid.
- **Matchmaker**: it remembers which acceptors a journal has used, so they can
  change.
- **Batcher**: it puts several writes in one round of votes.
- **Proxy leader**: it sends the rounds of the leader to the acceptors and counts
  their votes.
- **Replica**: it applies the records in order, and gives the result of each write.
- **Unbatcher**: it gives each writer its own answer.
- **Controller**: the one of the cell, in `cell status`, gives nodes to journals. The
  ones of a journal, in `journal status`, move that journal from a lost node to a spare.
  `Controller details` says what each of them does, or what it waits for and since
  when.

## What the machines need from the host

`parosd` runs on `io_uring`, and on nothing else on Linux. The default seccomp profile
of Docker blocks its three calls, so `compose.yaml` gives each machine the profile
`compose.seccomp.json`: the default one, and these calls. Where `io_uring` is not
allowed, `parosd` ends at once with code 70 and says what to allow.

## Limits

- No command deletes a journal, a tenant or old records.
- There is no TLS and no credential: who reaches a node can do everything.
- Linux x86_64 is tested. `nix run .#cell` can work on macOS, which is not tested.
  The image builds on Linux only.
- Another version of paros can need an empty cell: `docker compose down -v`, or
  `cell clean`.
- Everyone who reaches the cell can claim and release each journal.
- When nobody calls it, a `parosd` holds 35 to 60 open files, uses up to 8 %
  of one core, and writes 100 to 300 kB/s to its disk
  ([#2086](https://github.com/PierreZ/paros/issues/2086)).

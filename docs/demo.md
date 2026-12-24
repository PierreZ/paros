# A cell on one machine

Five `parosd` processes on your machine form a cell. You create a journal, write
to it, then kill processes and see that no record is lost.
`scripts/demo-cell.sh` runs the same commands and checks what they print. CI
runs it on Linux x86_64. macOS is not tested.

## Build

From a clone of `main`:

```sh
nix develop --command cargo build --release -p parosd -p parosctl
export PATH="$PWD/target/release:$PATH"
```

## Start five machines

Do the rest in one `bash`, in an empty directory.

```sh
export PAROS_CELL=127.0.0.1:4501,127.0.0.1:4502,127.0.0.1:4503,127.0.0.1:4504,127.0.0.1:4505
mkdir -p cell

machine() {
  local code=75
  while [ $code -eq 75 ]; do
    parosd --listen 127.0.0.1:450$1 --data ./cell/$1 2>>./cell/$1.log; code=$?; sleep 1
  done
}
for n in 1 2 3 4 5; do machine $n & done
```

A `parosd` ends with code 75 when its disk or its network failed. It must then
start again, and that is what the loop does. With each other code, the loop
ends. The log of machine 1 is `cell/1.log`. `PAROSD_LOG=debug` gives more lines.

## Form the cell

```sh
parosctl init
```

```
Machines:
  127.0.0.1:4501         - ready
  127.0.0.1:4502         - ready
  127.0.0.1:4503         - ready
  127.0.0.1:4504         - ready
  127.0.0.1:4505         - ready

The cell is ready
```

## Write and read a journal

```sh
parosctl tenant create acme              # The tenant `acme' has been created
parosctl create acme/orders              # The journal `acme/orders' has been created
parosctl write acme/orders hello         # Committed (position 0)
parosctl read acme/orders                # hello
parosctl show acme/orders                # the machines of each role
parosctl status                          # The cell is available.
```

`status` names the machine that is the controller of the cell. The next two
steps need it. `show` gives the machines of the journal.

## Kill one machine

Take one that is not the controller. Here it is 4502:

```sh
pkill -9 -f 'parosd --listen 127.0.0.1:4502'
parosctl status                          # 127.0.0.1:4502 does not answer
parosctl show acme/orders                # 4502 does not answer, and its roles
parosctl write acme/orders "one machine is dead"
parosctl read acme/orders
```

The write and the read work: the four nodes of the journal are a grid
of two rows and two columns, and it goes on without any one of them.
`status` needs about three seconds to see that a machine is silent. Then the
journal can be `Short`: a replica, a proxy leader, a batcher or an unbatcher was
on that machine, and it has no spare. `parosctl status details` names the roles.
While a replica or an unbatcher is down, each `parosctl write` can take a second or more, and none
is lost
([#2090](https://github.com/PierreZ/paros/issues/2090)). Start the machine
again:

```sh
machine 2 &
parosctl status                          # The cell is available.
```

## Kill the controller

Here it is 4503:

```sh
pkill -9 -f 'parosd --listen 127.0.0.1:4503'
parosctl status                          # soon, another controller
parosctl create acme/bills               # The journal `acme/bills' has been created
parosctl write acme/orders "the controller is dead"
parosctl read acme/orders
machine 3 &
```

Another machine takes its place in ten to fifteen seconds. Until then `status` still
names the dead one, or none, and `create` waits. Writes and reads do not need the
controller.

## Kill all five

```sh
pkill -9 -f 'parosd --listen 127.0.0.1:450'
for n in 1 2 3 4 5; do machine $n & done
parosctl read acme/orders                # every record
parosctl status                          # The cell is available.
```

For the first ten to fifteen seconds, `status` also says that no controller answers: the
journals work, and a `create` waits.

## Stop

```sh
pkill -f 'parosd --listen 127.0.0.1:450'
```

SIGTERM ends each `parosd` with code 0, and its loop ends too. The cell comes
back from `./cell` when you start the machines again. Delete that directory to
start from nothing.

## Not yet

- A machine that lost its directory joins again as a new machine, and `init`
  says that the old one lost its disk. The cell does not register it yet, so
  the journals do not get their spares back
  ([#1898](https://github.com/PierreZ/paros/issues/1898),
  [#1912](https://github.com/PierreZ/paros/issues/1912)). Do not delete the
  directory of a second machine.

## Limits

- `127.0.0.1` only: there is no TLS and no credential.
- Another version of paros can need an empty `./cell`.
- `parosctl write` takes the writer place of the journal: a program that wrote
  it before is refused at its next write.
- When nobody calls it, a `parosd` holds 35 to 60 open files, uses up to 6 %
  of one core, and writes 100 to 250 kB/s to its disk.

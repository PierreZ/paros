# parosd-sim

The simulation of a cell. Test only.

Five machines run `parosd::run` on the simulated network and disks of
moonpool-sim, under the nine fault levels of journal-sim. A program forms the
cell with `Client::init`. It stops `cell init` in the middle and starts it
again, or runs two at the same time.

Then the program is the controller of the cell: it writes real commands to the
control journal, which create tenants and up to two journals. Each machine
reads them and runs its tasks. The program opens each journal by its name, as a
client does, and writes to it. Two more writers append to the journal of the
election.

moonpool's fault engine chooses the faults. It takes down and wipes as many
machines as the journals can lose, never more. After the faults stop, the cell
must form if it did not (or `cell init` must say that the cell lost a
majority of its first members), each journal must settle, take a write and give back
every write that it acknowledged. The cell then has a created journal, or fewer
than three machines still have their first id. Every machine must give the same
tenants and the same journals.

## What turns a seed red

- **One cell**: two machines hold two plans.
- **Booked**: a machine runs a task that the controller did not book there.
- **One state**: a machine that is asked for a created journal says that there is
  none, or gives another booking. The client names the position of the creation,
  or none, as a new client.
- **Format**: a matchmaker does not read back all that it wrote to its store,
  or a node or a matchmaker finds its store gone and no fault took it.
- **Ready**: `cell init` says that the cell is ready, but a journal lost most of
  its first members with their disks, or the reverse.
- **Lost task**: a task runs again after its machine lost its disk.
- **One id**: a machine has another id than at its last start, and no fault took
  its manifest.
- **Votes** (the judge of journal-sim): a node forgets a vote.
- **Ledger**: a journal gives a record two times, gives one that nobody sent,
  or loses an acknowledged one.
- **Liveness**: the cell or a journal does not settle after the faults stop.
- A machine stops with no fault of its disk, or an assert fails.

At the levels with rot, `src/rot.rs` also damages every copy of one record of
a node. The store of that node then refuses to load, and its machine must
answer that the node is lost.

## The controls

`src/planted.rs` changes the disk of a machine as a wrong machine would leave
it. `FormatAgain` gives a wiped machine its old id. `OlderManifest` loses the
last "formatted" record. `LosesManifest` loses the whole manifest with no fault.
`LosesStore` loses the stores of the matchmakers of a machine with no fault.
`StopsReading` is a machine that reads the control journal one time after its
start, and then only when a client asks for something that it does not hold. A
judge must turn each one red.

## Run it

```
cargo build --profile campaigns -p parosd-sim --bin cell
target/campaigns/cell run wipe 12
target/campaigns/cell replay wipe <seed>
target/campaigns/cell older-manifest reboot 8
```

`tests/campaigns.rs` runs each level and each control on new seeds.

## Limits

- `src/controller.rs` plays the controller of the cell, until parosd has one
  (#1898, the cell controller). It registers no machine: a machine that lost its
  disk gets no new journal.
- The disk of a machine never gets full here. journal-sim does that.

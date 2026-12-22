# parosd-sim

The simulation of a cell. Test only.

Five machines run `parosd::run` on the simulated network and disks of
moonpool-sim, under the nine fault levels of journal-sim. A program forms the
cell with `Client::init` and writes to its two journals: one writer on the
control journal, two on the journal of the election. It stops `cell init` in
the middle and starts it again, or runs two at the same time.

moonpool's fault engine chooses the faults. It takes down and wipes as many
machines as the journals can lose, never more. After the faults stop, the cell
must form if it did not (or `cell init` must say that the cell lost a
majority of its first members), each journal must settle, take a write and give back
every write that it acknowledged.

## What turns a seed red

- **One cell**: two machines hold two plans.
- **Format**: the store of a matchmaker that was written is new again, or a
  node finds its store gone and no fault took it.
- **Ready**: `cell init` says that the cell is ready, but a journal lost most of
  its first members with their disks, or the reverse.
- **Lost task**: a task runs again after its machine lost its disk.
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
last "formatted" record. A judge must turn each one red.

## Run it

```
cargo build --profile campaigns -p parosd-sim --bin cell
target/campaigns/cell run wipe 12
target/campaigns/cell replay wipe <seed>
target/campaigns/cell older-manifest reboot 8
```

`tests/campaigns.rs` runs each level and each control on new seeds.

## Limits

- The machines do not read the control journal yet, and no controller exists:
  a run has only the two journals of the cell.
- The disk of a machine never gets full here. journal-sim does that.

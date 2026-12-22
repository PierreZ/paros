# replicated-state-machine-sim

The simulation of a replicated state machine on a whole paros journal, under
moonpool-sim. Test only.

Two to four members of `paros-replicated-state-machine` keep one ledger
(accounts, transfers and the history of the transfers) on the journal of
`journal-sim`: Paxos nodes, matchmakers, controllers and batchers on the
simulated disk and network, under each fault level of `journal-sim`. The
journal has one writer. Each member runs in a process of its own and keeps
nothing on a disk, so a crash loses it and the next boot starts from the
journal.

## A run

1. **Faults on** (30 s). Each member draws its moves: it reads to the end,
   proposes a transfer, settles a write with no answer, takes the writer from
   another member, writes a checkpoint, truncates. It also makes calls that
   must be refused, and lets a foreign program write records that the fold
   must void. The line between a member and its handle loses answers, and
   stops a member after a write so that another one can take over. At the
   levels reboot to cuts, whose faults restart few processes, a member also
   stops by itself, with odds 0.4 for each life after 1 to 40 s, and starts
   again with an empty memory.
2. **Faults off, moves on** (15 s). The faults of the journal stop. The
   members go on, so every level reaches the moves that need many calls.
3. **Quiet tail.** The journal settles. Each member in turn takes the writer,
   applies one transfer, writes a checkpoint and truncates. A new member then
   starts from the checkpoint at the floor, and every member must reach the
   end that it read.

## The judges

Each judge is a pure function of one event stream, and uses no paros crate.
`tests/judges.rs` shows each one on histories written by hand, and
`tests/campaigns.rs` turns each one red with a planted break.

| Judge | Rule | Planted break |
|---|---|---|
| agreement | every member holds the same state at the same position | a member reads some commands as garbage |
| once | the final history holds each answered transfer once, at its place and with its outcome, and no refused or unknown one | a write with no answer goes again at the end; a checkpoint forgets the last transfer |
| fresh | a read to the end, or a won writer, holds every transfer answered before the call | a read says that the journal ends too early |
| contract | no call ends in a way that its contract excludes | a truncate goes one record into the checkpoint run |
| converge | after the faults stop, each member does its turn, and every member and a new one reach the end | a member gets no answer to its reads |

The judges of votes and of the client table of `journal-sim` run on the
journal below too.

A campaign also fails when no seed did one of the moves of `unreached`
(`src/lib.rs`): a judge that reads no such move proves nothing about it.

## Run it

```sh
cargo build --profile campaigns -p replicated-state-machine-sim
target/campaigns/campaign run cuts 30
target/campaigns/campaign replay cuts <seed>
```

The runner draws the seeds. No test names one.

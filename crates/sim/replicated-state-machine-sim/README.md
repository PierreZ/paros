# replicated-state-machine-sim

The simulation of a replicated state machine on a whole paros journal, under
moonpool-sim. Test only.

Two to four members of `paros-replicated-state-machine` keep one ledger
(accounts, transfers and the history of the transfers) on the journal of
`journal-sim`: Paxos nodes, matchmakers, controllers and batchers on the
simulated disk and network, under each fault level of `journal-sim`. Each
member runs in a process of its own and keeps nothing on a disk, so a crash
loses it and the next boot starts from the journal.

A campaign runs in one of the two writer modes of the journal:

- **One writer.** A member writes only after it took the writer. It sends a
  write with no answer again at the same position, and the journal takes it
  once.
- **Many writers.** Every member writes, and the journal takes each write at
  its end. The library never sends a write again, because the journal would
  take it twice. The program proposes the same transfer again as a new write,
  and the ledger applies it once by its id. The records of the other members
  land before a checkpoint, inside it and across it, and it counts all the
  same.

## A run

1. **Faults on** (30 s). Each member draws its moves: it reads to the end,
   proposes a transfer, writes a checkpoint, truncates. With one writer it
   also settles a write with no answer and takes the writer from another
   member, goes on with a checkpoint that a depose cut, and writes one when it
   does not know yet that it was deposed; with many it proposes a transfer with no answer again. It also
   makes calls that must be refused, and lets a foreign program write records
   that the fold must void. The line between a member and its handle loses
   writes on their way and answers of every call, and stops a member after a
   write so that another one can act.
   Half of the members can write only one or two records of a checkpoint at a
   time, and a member often waits before a checkpoint, and waits or stops
   between two such writes. With many
   writers, commands of the others land inside the run then, and a foreign
   program at times begins so many runs that the fold drops it. At the
   levels reboot to cuts, whose faults restart few processes, a member also
   stops by itself, with odds 0.4 for each life after 1 to 40 s, and starts
   again with an empty memory.
2. **Faults off, moves on** (15 s). The faults of the journal stop. The
   members go on, so every level reaches the moves that need many calls.
3. **Quiet tail.** The journal settles. Each member in turn takes the writer
   (with one writer), applies one transfer, writes a checkpoint and truncates.
   With many writers, the others propose transfers meanwhile.
   Some members get no answer to any transfer, some none to any
   truncate, and some none to any write of their checkpoint, as when the journal answers each call
   later than they wait: they learn from a read what landed, and go on.
   In one seed of four, every member writes its checkpoint one record of 48 bytes
   at a time and gets no answer to any: the slowest run that a member can meet.
   The line also loses one transfer on its way in the turn of some members,
   the first read of the floor after a truncate with no answer, and most
   answers to a copy of a write that landed.
   With many writers, such a write can also land after some more reads. A new member then
   starts from the checkpoint at the floor, and every member must reach the
   end that it read.

## The judges

Each judge is a pure function of one event stream, and uses no paros crate.
`tests/judges.rs` shows each one on histories written by hand, and
`tests/campaigns.rs` turns each one red with a planted break.

| Judge | Rule | Planted break |
|---|---|---|
| agreement | every member holds the same state at the same position | a member reads some commands as garbage; a member loses the commands inside a checkpoint, or a new one those between the floor and its checkpoint (many writers) |
| once | the final history holds each answered transfer once, at its place and with its outcome, and no refused or unknown one | a write with no answer goes again at the end; a checkpoint forgets the last transfer; the ledger does not know a transfer by its id (many writers) |
| fresh | a read to the end, or a won writer, holds every transfer answered before the call | a read says that the journal ends too early |
| contract | no call ends in a way that its contract excludes | a truncate goes one record into the checkpoint run; a member whose truncate is refused forgets a write that waits; a member never sends a lost write again; a member leads again with a uuid that it wrote with |
| converge | after the faults stop, each member does its turn with a transfer proposed inside it, and every member and a new one reach the end | a member gets no answer to its reads; a member forgets its checkpoint when an answer is lost, and writes a new one (many writers); a member waits for each part of its checkpoint in turn, so a long run is too slow (many writers) |

The judges of votes, of the stores and of the client table of `journal-sim`
run on the journal below too.

A campaign also fails when no seed did one of the moves of `unreached`
(`src/lib.rs`): a judge that reads no such move proves nothing about it.

## Run it

```sh
cargo build --profile campaigns -p replicated-state-machine-sim
target/campaigns/campaign run cuts one 30
target/campaigns/campaign run cuts many 30
target/campaigns/campaign replay cuts many <seed>
```

The runner draws the seeds. No test names one.

# election-sim

The simulation of the election of `paros-client` on a whole paros journal,
under moonpool-sim. Test only.

Three to five members elect a leader on the journal of `journal-sim`: Paxos
nodes, matchmakers, controllers and batchers on the simulated disk and
network, under each fault level of `journal-sim`. The journal has many
writers. Each member runs in a process of its own, with a candidate and an
observer that asks who leads. It keeps nothing on a disk, so a crash makes a
new candidate. The registers of the election run in processes of their own, in
memory, and moonpool-rpc carries the beats.

## A run

1. **Faults on** (45 s). On some seeds the journal starts with a small set of registers in force, from a
   leader before the run, and the other registers are back: the leaders take them in. The write of that set is a part of the work: the members start when it
   lands, before or after the faults stop. The seed draws the work of the run: 1 to 4 won turns,
   and one truncate on most seeds. The members go on when it is done. A candidate waits for its turn, leads for a while, and
   resigns, waits again with the same session, or forgets its session. It also
   gives up a wait. A leader is cut from the journal at times, for longer than
   the timeout too, and another member can end its session just then. At other
   times it is blind: its beats count, and its reads get no answer. The line to the
   registers loses calls and answers, sends old calls again, and cuts a member from some
   registers or from all. A register starts again with nothing, and some stop for
   good, one after the other, while the others in force stay a majority. A program
   also stops by itself at times, and starts again with nothing. On about half
   of the seeds one member stops for good. The observer also ends a session
   that is alive, copies old records, writes garbage, and sends beats with the
   highest number that there is. The line between a
   member and its handle loses answers, lands a write late, slows a checkpoint
   and leaves a truncate with no answer.
2. **Faults off, moves on** (15 s). The faults of the journal stop. The members
   go on, so every level reaches the moves that need many calls. Then the
   members and their lines attack no more. A leader resigns only while the work asks
   for more won turns, and else it leads on until the truncates are done. A run that does not end it within 120 s after the faults
   stopped is red, and the error names what is left (`liveness: the work did not
   end ...: 0 of 1 truncates`).
3. **Quiet tail.** A candidate now only leads when it has the turn. The journal
   settles, and a new candidate starts from the checkpoint at the floor. The
   run ends when the election and the journal are settled for three looks in a row, one
   timeout of a session apart (`src/settled.rs`, and "The end of a run" in
   `crates/sim/journal-sim/README.md`). The election is settled when one leader leads and did
   not change since the last look, each register that is there is in force, the journal got
   shorter twice, and no
   record is missing below one that a read showed. A member reads several pages
   at once, so the last record can show before the one below it. All of it must end 120 s
   after the last fault, and the work that was left takes a part of that time. The error names
   each thing that is open.

The report prints two times, each with the seed that has the longest one: `from the last fault
to a settled journal` and `from the last fault to the end of the run`. The first one includes the
15 s of attacks after the faults and the work that was left. A run whose end is red records no
end. Nothing judges these times.

## The judges

`work` is a check of the run itself. Each other judge is a pure function of the event stream and of the records of the
journal, and uses no paros crate. `src/truth.rs` has the rules of the election,
written a second time. `tests/judges.rs` shows each judge on histories written
by hand, and `tests/campaigns.rs` turns each one red with a planted break.

A process measures the lease and the timeout on its own clock. `learns`, `patient` and
`reads` allow the error that the clocks of the run have (`ClockError` of moonpool): with
exact clocks, which is each run below the cut level, they allow nothing more than the
lease, or for `patient` nothing less than the timeout.

| Judge | Rule | Planted break |
|---|---|---|
| agreement | two members at the same position hold the same state | a member reads some commands as garbage |
| truth | a member names the leader and the term that the records below its position give, and a candidate that resigned has no open session | every member reads some ends of a session as garbage |
| terms | a term has one holder, and a call never names a term lower than one known before it started, nor a term that was given up | a read says that the journal ends too early; a candidate takes the term of another one |
| learns | a leader stops to believe that it leads at most one lease after a higher term is known | the lease of a member is longer than the timeout |
| alone | two candidates never believe at once that they lead, unless the nemesis ended the session of the first one | the lease of a member is longer than the timeout |
| patient | a candidate ends the session of another one only when no beat of it counted for the timeout, except by a record that the nemesis wrote | the times of a member are a quarter of those of the others; a member takes one register for a majority |
| reads | a candidate sends beats no later than one lease after the last read that got an answer | the reads of a blind member say that nothing is new |
| contract | no call ends in a way that its contract excludes, and two reads show the same record at a position | a truncate goes one record into the checkpoint |
| work | the members end the work that the seed asks, 120 s after the faults stopped at the latest | no truncate lands |
| stays | after the faults stop, one live candidate leads, keeps its term for two timeouts, and every member and a new candidate name it | no beat reaches a register; nobody ends a dead leader; no new set of registers lands |
| whole | after the faults stop, each register that did not go for good is in force | no record that takes a register in lands |
| short | after the faults stop, the journal lets records go twice and ends short, and a new candidate starts from a checkpoint; a run has no more checkpoints than its records ask for | no truncate lands; no checkpoint ends |

The judges of votes and of the client table of `journal-sim` run on the
journal below too.

A campaign also fails when no seed did one of the moves of `must_reach`
(`src/lib.rs`): a judge that reads no such move proves nothing about it.
Three of them happen inside the 45 s of the faults: a candidate wins the turn, the
journal lets records go, and all of the work ends.

## Run it

```sh
cargo build --profile campaigns -p election-sim
target/campaigns/election-campaign run cuts 30
target/campaigns/election-campaign replay cuts <seed>
```

The runner draws the seeds. No test names one. With a file name after the seeds, `run`
also writes how many seeds did each move to that file: every night shows the moves that the
fewest seeds did (`crates/sim/journal-sim/README.md`, "The nightly run").

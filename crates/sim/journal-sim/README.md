# journal-sim

The simulation of one paros journal under moonpool-sim: clients make the
four calls, an operator and journal controllers change the nodes and the
matchmakers, faults stay on while they run, and judges read one event
stream. In three seeds of eight, many writers write the
journal at once, and one of them claims it and releases it at times. `AGENTS.md` is the map of the code.

## The judges

Each judge is a pure state machine over the event stream. It shares no code
and no type with the journal, so it cannot agree with a bug. Each one has
hand-written histories in `tests/judges.rs` and `tests/stores.rs`, and each red test names its
rule.

- **chain**: the writers write one hash chain. Every acknowledged block is
  in the chain at its position, with no hole, no swap and no lost block.
  A read gives only blocks that a write of the same journal sent.
- **fresh reads**: a read never sees a journal older than what a client
  already learned from an earlier answer, and never sees a leader that
  earlier answers showed was replaced for good.
- **fence**: once the stream proves that every lead of a writer ended
  (each set leader that replaced it answered `Leader`, or a view named
  the new leader, as many as the leads that the uuid may have had: a uuid
  may lead again), no write or truncate of that writer sent after that
  event is accepted. A write is
  accepted only under a leader that a set leader that may have applied
  named, or that a view showed. The same holds for "no leader": a claim ends
  it, a release starts it again, and a write under no leader sent after its
  last lead ended is not accepted.
- **inputs**: each input that the journal must refuse (a set leader to
  the unset uuid, an empty write, a change outside the pool, a forged tag, and more)
  gets exactly the refusal that the journal promises.
- **votes**: an acceptor never takes back what it promised or voted, and
  never writes a vote below its promise, except a rewrite of the vote that
  it holds (a scrub). A stale accept is red at its write, sent or not.
- **stores**: what the store of a node or a matchmaker reads back at a
  boot is what its writes left there: every batch that the store returned
  for, and the last batch whole, not at all, or its records without its
  scalars when a crash came before the store returned. A record that is
  gone is red, unless the boot reports it damaged; the fault engine must
  then see that damage (`src/under_test/agreement.rs`). A damaged trimmed
  state can read well again, and it can go away once the store holds each
  slot that it owes.
- **whole**: a node reports its store whole only after a scrub read, or the
  node wrote again, each record that the simulated disk surely reads wrong
  (departure M12): a record where a lost or a misdirected write left another
  value is among them, one under a torn write is not. It judges inside the
  process of the node, at each report (`src/under_test/whole.rs`).
- **offers**: a journal controller moves the journal only onto a node whose
  newest report says, as a spare, that its store is whole (departure M12). It
  judges inside the process of the controller, at each move that leaves
  (`src/under_test/offers.rs`).
- **held**: a node or a replica reports its watermark only when each slot
  below it is on its disk: the garbage collection counts on that report. It
  judges inside the process of the learner, at each batch with a report (a
  leader counts its own one) and at each message that carries one
  (`src/under_test/held.rs`).
- **silent batchers**: a handle sends no copy of a request to a batcher that
  just left one with no reply for a re-send period, while another batcher
  left no copy with no reply whose wait ended in the last periods (departure
  D20). A wait counts only silence (D22), so it can outlast a period: the
  client measures the silence below the handle
  (`src/under_test/silence.rs`).
- **released**: a matchmaker ends on a release only when the program asked it to
  leave and the newest chosen set does not name it, and no later chosen set names a
  matchmaker that ended on a release: its machine deletes the store
  (`src/judge/released.rs`, #2451 (a matchmaker that works can leave)).
- **places**: a batcher, an unbatcher, a proxy leader or a replica that answers no
  controller for a whole window gets a new place, as a cell gives it another
  machine (`src/under_test/helpers.rs`). A replica that never opened its store at its
  place keeps it. A task that knows the new place sends
  no work and no ask to an old one (an answer goes to the task that asked), and each move goes up by one generation (#2286
  (replace dead roles)).
- **writers**: on a journal with many writers, each write lands once and
  whole, at the position that its answer names, and after every write that
  was acknowledged before it was sent; a refused write never shows; a
  write under no leader is never answered `Duplicate` or `Truncated`. With one
  writer or many, a client of
  the table never sends a request while an earlier one waits for its
  reply: the table would drop one, and nobody would answer it ([`specs/tla/many-writers/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/many-writers/)). In the quiet
  tail, three writers write at once, and each one must see its writes
  acknowledged, sending each unknown write again under its ticket (the same
  request of the client table), which must land once.
- **agreement**: the tasks hold one thing where the protocol allows one. All
  the votes at one slot and ballot name one value, all the learned records
  of a slot too, a ballot binds one configuration, and a generation has one
  matchmaker set.
- **views**: an answer agrees with the view that it carries. A truncate that
  applied trimmed what it asked for, a refusal names a reason, a refused
  write never shows, and a journal that had a leader always names one.
- **settle**, the judge of the quiet tail: after the faults stop, the
  journal converges to one stable state. Each move, retirement, handover
  of the matchmakers and heal of a wiped node that started ends; one live
  node leads; each member follows the leader's configuration; each
  matchmaker of the set in force serves it; each batcher, unbatcher, proxy
  leader and replica runs again; one more write is acknowledged; and each
  member learns the log up to the highest chosen index that a store held at
  that answer. Each replica of the replica tier learns the log too: a replica
  answers a client only for a slot that it applied, so a tier that still copies
  its state answers nobody, although the leader chooses each write. The journal must stay
  settled, with no member that the controllers of this run call silent (after one or two missed
  windows of beats), and with one leader, ballot and configuration, for four windows of
  beats as the notes of the quiet tail see it, two each second: a journal that keeps
  electing leaders is not a stable state, and neither is one whose
  matchmaker set in force changes. A wiped node that is still a member at
  the end is red: a wiped node answers that it is lost, so the controller
  heals it first, and the fault engine keeps a spare for it (the node pool
  of `paros_journal::shard`, #1746 (stricter journal-sim judges), item 4).
  Each member of
  the matchmaker set in force is in the pool of matchmakers that the
  topology drew. A matchmaker of the set before the set in force that
  froze must know its successor, unless its machine is kept off (L26,
  closed): item M3 of `paros-controller` tells each party that missed the publication, a
  member of either set or a node, and item M2 replaces a member of the set
  in force that lost its store.
  Once the judge finds the journal settled, the view that its leader
  declared names no next or older configuration (#1746, item 6): a shard
  that stays keeps hosts from the faults that nothing needs any more.
  Registrations and bookings are not judged yet (#1853).
  The quiet tail also waits until every shard of the journal keeps the clean
  copies that its rule needs, which moonpool asserts for each shard at the end of
  the run. A move to nodes that tolerate fewer failures asks more copies of the
  replicas, and then damage that the faults were allowed to do must be repaired
  first.
- **answered**: once the quiet tail finds the journal settled in one
  leadership, every write and every read sent while it stays in that
  leadership is answered before the call timeout of its handle: 3 s in which
  nothing of the call moves (#2331 (large writes on a slow link)). One that
  ends `Unknown` then is red, also while a replica learns a later write
  (#1844 (batcher walks through dead nodes),
  #2043 (a read asks spares before members)).
  One walk makes every acceptor answer the readers after the read window
  (`under_test/slow_watermarks.rs`), and its control, a handle that forgets the
  question by then, turns this judge red.

A campaign in waves (`Campaign::waves`, #1870 (several chaos windows))
runs three windows of faults with a quiet gap of 120 to 150 s between two
of them (moonpool's `chaos_rounds`). At the end of each window but the
last, the workload waits until the journal settles, by the rules of the
settle judge, within the shortest gap; the next window then starts on the
journal that settled. The clients still write in a gap, so the judge lets a disk
be late there by the time that the code keeps a learned record in memory
(`System::learned_late`: 1.05 s, the wait of the code and one beat, with no
time of the disk in it; a report
of a learner comes sooner only while the beats of the leader move). The last write,
the many writers and the last reads run only in the tail of the last
window, which is the one of every run ("The end of a run"). The walk `the_journal_settles_between_waves_of_faults` runs the
top level in waves, and its red control is a move that never ends
(`a_move_that_never_ends_turns_red_in_a_quiet_gap`).

The report of a campaign prints how long the end of its runs took, in simulated time: the
longest time from the last fault to a settled journal, to the end of the run, the longest silence of one actor
after the journal settled, and in waves the longest time from
the end of each window but the last to a settled journal, each with its seed (`src/longest.rs`). Nothing
judges these times. The night runs no campaign in waves: `nightly waves <level> <seeds>` runs one,
and `nightly replay-waves <level> <seed>` prints the times of one seed.

A journal on hard disks (`ParosJournal::on_hard_disks`) gives every machine a disk
of 100 operations each second and keeps no old record in memory. In its quiet
tail, a program writes one block after the other, and three readers read the
journal beside it. The walk
`readers_beside_a_writer_get_their_pages_from_hard_disks` runs it. The walk
`a_page_read_one_record_at_a_time_still_comes` runs it on a store that reads each old
record with a disk call of its own: a page then takes longer than the call timeout, but
the disk works, so each reader must get its page. Neither
walk has a red control: a store that reads one by one is caught by the unit test
`a_page_of_old_records_takes_few_disk_calls` of `paros-journal-moonpool`, and a page that
asks its store more than once by `a_page_asks_its_store_once` of `paros-journal`.

The stores of a run have files of 64 KiB, so that a run fills and merges many of them.
A journal on the stores that parosd ships (`ParosJournal::with_shipped_stores`) has the
file sizes of parosd: a pair of 64 MiB, a growth step of 256 KiB and an open that reads
1 MiB of hints at once. Its writes are those of every run, so its files reach a few
megabytes: it never fills one, and never merges one. The walk
`the_journal_runs_on_the_stores_that_parosd_ships` runs it, and checks that a file grows
past 1 MiB at calm. Its red control is a store of these sizes that loses each vote
(`a_loss_on_the_stores_that_parosd_ships_turns_red`).

The fault levels stay inside what the journal can heal (Pierre,
2026-12-12: no excuses, and the system always converges), but at the edge
of what its F allows. No process is lost for good at any level, and moonpool
never wipes the disk of a matchmaker process. A task that holds no
data is lost for good: from the reboot level on, a batcher, an unbatcher or a
proxy leader of a part of the seeds never answers at its address again, and
the journal goes on at its next place. The seed draws how long the cell waits before it
books that place: not at all, some seconds, or until the faults stop. So a journal also runs
for a while on the helpers that are left, down to one proxy leader of three.

One seed in eight runs a single journal (`Replication::Single` of
paros-journal, like the `single` mode of fdb): its first configuration is one
node, and the journal refuses every move. The fault engine takes no copy
that the shard of the nodes needs, so that node only reboots; the other
faults and the inputs stay as in a replicated seed. A replicated journal
refuses a move to fewer than three nodes: such a set survives no failure,
and a damage hidden since before the move breaks it once the old members
retire.

About three replicated seeds in ten whose node processes hold one run an
acceptor grid (Compartmentalized Paxos §3.2, `JournalConfig::quorum`): 2 by 2,
2 by 3 or 3 by 2. Every configuration of that journal has the grid's shape,
every move of the operator names `rows * cols` nodes, and the fault engine
keeps all but one node of each configuration (`paros_journal::shard::keep_of`),
the failures that the grid tolerates.

## The end of a run

`src/end.rs` holds one check of the end of a run. journal-sim, `election-sim`,
`replicated-state-machine-sim` and `parosd-sim` use it. A simulation names its conditions (`Settled`), and the
check does the rest.

- **Settled** means that three looks in a row find nothing open. One look that finds something
  open starts the count again. The looks are one pace apart, from the start of one to the start of
  the next, because a look at a cell asks its machines and takes time. The pace is the time after which the
  system acts on a silent member. For a journal that is two windows of beats, the most of any run, so three looks
  span the four windows of the judge `settle`. For the election and for a cell it is the timeout of a session.
  The failure detector of a machine can take longer (`docs/design/timers.md`): what it changes
  later is open at the next look, and nothing looks for it after the run ended.
- **The conditions of a journal** (`src/end/journals.rs`) are the rules of the judge `settle`,
  no view beyond the configuration in force, the clean copies of each shard, no process down,
  no failed disk, and each node that left proven as a member again. A change between two looks
  is a condition too. In a run of several journals each one has its own
  end and budget, from the same last fault, so a red journal leaves the others to end. The run
  ends at one instant at which all of them are settled (`src/workload/gate.rs`). A journal that
  only waits for another one is not silent.
- **The steps**: the journals settle, the last writes run, the journals settle, the last reads
  run, the journals settle. A journal that changed since the reads started is read again. The
  looks go on beside the writes and the reads. A simulation can start the last work at the first
  settled look (`End::reaches`): only three looks in a row after the last write then decide, and
  the clock runs until they are seen, also during the writes. `parosd-sim` does so after it stops or brings back a machine.
- **One budget** of 120 s (180 s for a cell) covers all of it. "Settled" is asked only of a journal that the last
  work does not write to:
  - While the last writes run, the replicas follow them, so an open condition is not charged.
    Only silence is. In a run that was never settled, all of that time is charged.
  - When nobody writes (each wait, the last reads), the time in which the journal is not settled
    is spent for good: from the last fault until three looks in a row find nothing open, and
    again after each later look that finds something open. While the journal is settled, only
    silence is charged.
  - Silence is counted for each writer and each reader that still has work: the time since its
    own last answer, for a read one that goes further in its pass. The longest one counts, so
    a reader that gets no answer is red also while the others get theirs, and the red message
    names it.

  So a hard disk may take minutes, a journal that stops answering is red, and a journal that
  changes for ever is red too.
- **A red judge** does not end the check. The end runs to its real end, as for a healthy run,
  and the simulation then runs every judge on the whole run. The run stays red.
- **The red message** names how the budget was spent, each open condition, how many looks in a
  row were settled, and the work that is left.

`tests/end.rs` shows the check on a made-up system, with one planted break for each rule.

## The nightly run

A judge says that nothing wrong happened. It cannot say that the hard paths
ran. So the workflow `.github/workflows/journal-sim-nightly.yml` runs the
binary `nightly` every night: many new seeds at each level (calm, reboot,
messages, cuts, long down, wipe, torn write, rot, top). Four more jobs of each
level run what is built on the journal. The night fails when a seed is red
or stalled, and when an entry of the list below held on no seed of any
level. Each level also runs 20 seeds twice under moonpool's determinism
canary (`nightly canary`): a seed that draws differently the second time
fails the night. A share of the seeds runs two journals on the same machines
(`nightly two`), and each journal is judged alone. The nonce of a block names
its journal, so no two journals of a run hold equal bytes: a record of one
journal (one tenant) that shows in another one is red. The controls are the two
crossings of `src/under_test/crossed.rs`. One more job at rot runs a
strike that needs some hundred seeds of its own (`nightly old-base`), and one more
at top runs a journal on hard disks (`nightly hard-disks`). The last extra job runs a
twelfth of the seeds of each level on the stores that parosd ships
(`nightly shipped-stores`), and some seeds of the cell on them (`cell shipped-stores` of
parosd-sim). Each red seed is
named in the log, to replay with `Campaign::replay`. Nothing starts a fix by itself.

An entry of a must-reach list that three seeds of a night reached is green, and a night
with other seeds can miss it. So the last job also counts the seeds that reached each
entry of the lists of journal-sim, of `parosd-sim`, of `replicated-state-machine-sim` and
of `election-sim` (`src/night.rs`). It shows the 20 entries of each list that the fewest
seeds reached, beside the five nights before, in its log and in the summary of the run.
Such an entry gets a steer of the workload or of the faults. The artifact
`reach-history` keeps the counts of every entry for the last 90 nights, one line of JSON
for each list of each night. The table judges nothing: only an entry that no seed reached
is red.

To run it locally:

```sh
cargo build --profile campaigns -p journal-sim --bin nightly
target/campaigns/nightly run calm 100 calm.hits
target/campaigns/nightly canary calm 20
target/campaigns/nightly two calm 50
target/campaigns/nightly waves top 20
target/campaigns/nightly judge --sum journal.sum *.hits
target/campaigns/nightly history nights.jsonl today journal=journal.sum
```

A seed of a campaign in waves replays with `nightly replay-waves <level> <seed>`.

## A seed that never ends

A campaign draws new seeds on each run and reports at its end. So that a run that is cut
still names what it ran, it prints a line when a seed starts and when it ends, with the
time it took (`src/watch.rs`). nextest shows no output of a test that it had to stop, so the
lines also go to the file that `SIM_SEEDS_FILE` names, and each campaign job of CI
prints that file at its end, also when it was cut. A seed that runs for more than 20 minutes turns the campaign
red at once: the red line names the seed and the last event of each journal. The
other seeds of that campaign get no verdict then. A seed near the limit
is a finding too: most take under a minute, and the slowest ones in waves take some minutes.
parosd-sim names its seeds with the same code.

## The must-reach list

`src/must_reach.rs` holds the list; this table is the same list, and the
test `tests/must_reach.rs` fails when the two differ. A **mark** is the
message of a coverage mark that moonpool counts: a `probe!` of
paros-journal (`crates/lib/paros-journal/src/probe.rs`) or of paros-consensus, or an
`assert_sometimes!` of journal-sim. A **count** is a kind of answer, event
or `shard!` declaration that the workload counts. Every input class of
`src/inputs.rs` (`CLASSES`) is on the list too.

No entry is optional. An entry that no seed reaches gets a steer of the
workload or of the faults, never a place on a list of excused entries.
Every probe of paros-journal is on the list. A few answers of a node have
no mark, because no run of this journal can reach them, or reaches them
only through a race that no steer aims at; each says why
beside its match arm: a write above the limits (the handle refuses it
first), a read not served (a lagging replica's trim-point jump that
races a read inside one read window), a move onto a node that a
matchmaker holds retired (the controller or the settle tail offers a
node that left before the retirement that the operator asked shows), a
move refused because the round counter ran out (the judge of the inputs
is red on it), and the controller hold of rule 11 (one pool for every
node).

### The four calls, as the client sees them

| Kind | Name | Proves |
|---|---|---|
| count | `written` | a write inside the limits is acknowledged |
| count | `duplicate` | a write sent again is applied once (the retry of a lost answer) |
| count | `refused` | a write of a stale leader or at a taken position is refused |
| count | `truncated` | a call below the first position answers truncated |
| count | `records` | a read returns the records from its position |
| count | `leader` | a set leader with the right old leader wins |
| count | `leader refused` | a set leader with a wrong old leader loses |
| count | `trimmed` | a truncate of the leader applies |
| count | `truncate refused` | a truncate of another leader is refused |
| count | `too large` | a write above the limits is refused whole (#1708 (10 MB payloads)) |
| count | `unknown` | a call with no answer is judged both ways |

### The four calls, as a client hears them

| Kind | Name | Proves |
|---|---|---|
| mark | `paros-journal: a client hears a write accepted` | a leader acknowledges a write once its slot is chosen |
| mark | `paros-journal: a client hears a write duplicate` | a write at a taken position with its own records is answered with the first position |
| mark | `paros-journal: a client hears a write refused` | the fence of the leader uuid refuses a write |
| mark | `paros-journal: a client hears a write truncated` | a write below the first position is refused |
| mark | `paros-journal: a client hears a set leader won` | a set leader is a compare and set that wins |
| mark | `paros-journal: a client hears a set leader refused` | a set leader is a compare and set that loses |
| mark | `paros-journal: a client hears a truncate applied` | a truncate is decided by Paxos |
| mark | `paros-journal: a client hears a truncate refused` | a truncate is fenced like a write |
| mark | `paros-journal: a client hears a release won` | a release of the journal is decided by Paxos |
| mark | `journal-sim: a claim shuts out a write under no leader` | many writers write until one claims the journal, and then the others are refused |
| mark | `journal-sim: one of many writers writes under its claim` | a writer that claims a journal of many writers writes alone |
| mark | `journal-sim: anyone writes again after a release` | a release opens the journal to every writer again |
| mark | `paros-journal: a node answers a read with records` | a read at its linearizable point returns a page |
| mark | `paros-journal: a node answers a read truncated` | a read below the first position is refused |
| mark | `paros-journal: a node answers not leader` | a node that does not lead names the leader it knows |
| mark | `paros-journal: a write is applied across a move` | a write proposed before a move is acknowledged after it |
| mark | `paros-journal: a grid journal chooses writes in every column` | a leader of a journal on an acceptor grid learns its writes chosen in each column of the grid |
| mark | `paros-journal: a grid leader leads with a prior configuration` | a leader of a grid journal leads while a configuration before its own is in force: its Phase 1 sealed a row of it |
| mark | `paros-journal: a leader proposes a batch` | a leader proposes a batch of requests as one slot (§4.1) |
| mark | `paros-journal: a leader drops a copy of a request in flight` | a leader proposes no copy of a request that a slot it proposed at its ballot holds |
| mark | `paros-journal: a node draws a timeout as it joins or leaves` | a node that a move puts into or takes out of the configuration of its next campaign draws a new election timeout |
| mark | `paros-journal: a leader outside waits like a member` | a leader outside its configuration waits for a stalled slot as long as a member, and not for the widest election timeout of a spare |
| mark | `recover: a leader outside its configuration resigns on a stalled log` | a leader outside its configuration whose slot stays open for a timeout resigns |
| mark | `paros-journal: a node announces itself to the controllers` | a node tells each controller that did not ask it for feedback for two controller beats where it is |
| mark | `paros-journal: a matchmaker announces itself to the controllers` | a matchmaker tells each controller that did not ask it for feedback for two controller beats where it is |
| mark | `paros-journal: a node gives a batch back` | a node that does not lead gives a batch back to its sender, with a hint |
| mark | `paros-journal: a node persists the packets that wait at once` | a node steps the packets that wait behind its input, and persists them once (group commit) |
| mark | `paros-journal: learned slots waited their whole time` | a quiet task writes the learned slots that waited for a sync (`Tunables::learned_wait`) |
| mark | `paros-journal: many learned slots go to the disk with no sync` | a task writes many learned slots before a sync comes (a buggify lowers the number) |
| mark | `journal-sim: a crash takes learned slots that waited` | a crash takes learned slots that no report named: the task learns them again |
| mark | `paros-journal: a replica persists the packets that wait at once` | a replica steps the packets that wait behind its input, and persists them once (group commit) |
| mark | `paros-journal: a lost replica holds again what it reported` | a replica whose store was lost is a whole copy of the tier again (`shard::replicas`) |
| mark | `paros-journal: a proxy leader runs the Phase 2 of a slot` | a proxy leader sends the `Accept`s of a slot that a leader delegated, or its `Commit` (§3.1) |
| mark | `paros-journal: a batcher sends a batch` | a batcher sends a lane to the node it believes leads (§4.1) |
| mark | `paros-journal: a batcher moves to the hinted leader` | a batcher follows the hint of a node that does not lead |
| mark | `paros-journal: a batcher asks every node on a client resend` | a batcher sends a copy that a client sent again to every node (D9) |
| mark | `paros-journal: a batcher follows the first hint it asked for` | a batcher follows the first hint of a refusal of a copy sent to every node |
| mark | `paros-journal: a batcher drops a repeated copy` | a batcher sends a repeated copy of a request no second time |
| mark | `paros-journal: a batcher ignores a stale refusal` | a batcher holds no batch again for a repeated or late refusal |
| mark | `paros-journal: a client ignores a stale refusal` | a client follows only the refusal of the node it sent its last copy to |
| mark | `paros-journal: an unbatcher scatters the results of a slot` | an unbatcher sends each result of a slot to its client (§4.2) |
| mark | `paros-journal: a client sends a request again` | a client with no reply sends the same request again, to another batcher or node |
| mark | `paros-journal: a client passes over a silent batcher` | a client sends no copy to a batcher that left one with no reply, while another one is not silent |
| mark | `journal-sim: a replica gets a new place` | a replica that is silent gets a place with an empty store (#2286 (replace dead roles)) |
| mark | `paros-journal: a replica that moved holds the whole copy` | the store at the new place takes the place of the old one in the tier (`shard::replicas`) |
| mark | `paros-journal: a former replica ends, the new one holds it all` | the store of an old place goes only when the new one holds as much |
| mark | `paros-journal: a replica that moved tells the nodes where it is` | a replica at a new place that hears no leader for two controller beats says where it is |
| mark | `paros-journal: a node learns from a replica that it moved` | a node hears the new place of a replica from the replica, before its program reads it |
| mark | `catch-up: a replica pulls from the former store of its place` | a new replica pulls the slots that it misses from the store of its old place |
| mark | `paros-journal: controller: finds a helper or a replica silent` | a controller names a batcher, an unbatcher, a proxy leader or a replica that answered none of its asks for a whole window (#2286 (replace dead roles)) |
| mark | `paros-journal: a proxy leader tells a node its new place` | an acceptor whose list is old answers a proxy leader at the place that its message names |
| count | `batcher moved` | a batcher that is silent gets a place on another machine |
| count | `unbatcher moved` | an unbatcher that is silent gets a place on another machine |
| count | `proxy leader moved` | a proxy leader that is silent gets a place on another machine |
| mark | `journal-sim: a batcher at a new place gets a request` | a running client sends its requests to the new place of a batcher |
| mark | `journal-sim: an unbatcher at a new place gets results` | a running leader or replica sends results to the new place of an unbatcher |
| mark | `journal-sim: a proxy leader at a new place gets a slot` | a running leader hands a slot to the new place of a proxy leader |
| mark | `journal-sim: a write lands under faults after a helper moved` | clients write while helpers move |
| mark | `journal-sim: a write lands with one proxy leader of three` | one proxy leader is enough: a client sends a write and gets its answer while the two others of its journal do not run (Compartmentalized Paxos §3.1, `f + 1` for `f` failures) |
| mark | `journal-sim: a helper that was replaced runs beside the new one` | the old helper of an index still runs when the new one starts: the judges hold with both |
| mark | `paros-journal: a client asks every node on a resend` | a client with no batcher and no reply sends the request again to every node |
| mark | `paros-journal: a client reads again at the next node` | a client with no page within a read window reads at the next node |
| mark | `journal: a client's last request is answered from the table` | a copy of a request that ran is answered from the client table, and runs no second time |
| mark | `reply: the replica of a slot answers its clients` | the replica `slot % replicas` answers the clients of the slot (Compartmentalized Paxos §3.3) |
| mark | `reply: a replica answers a copy in a slot of another one` | every replica answers a copy of a request that ran, also in a slot that another replica answers (#1990 (every replica answers a copy)) |
| mark | `journal-sim: a replica with a lost store learned again` | a replica whose store a wipe or damage took starts empty under its index and learns the log from the nodes |
| mark | `journal-sim: the journal waits for a replica alone` | after the faults stop, every rule of the settle judge holds but the one of the replicas: one still learns the log |
| mark | `batcher: a held batch goes to a new leader` | a batch that a node gave back goes to the next leader |
| mark | `journal-sim: a write is acknowledged across a move` | a client hears a write acknowledged after a move that ended while it waited |
| mark | `journal-sim: a read is answered across a move` | a read dropped by a move is answered after it (the core drops a read whose configuration moved) |

### The orphan vote (#1709 (orphan vote blocks reads))

| Kind | Name | Proves |
|---|---|---|
| mark | `beat ack: a member reports a vote past the leader's frontier` | a leader fills the slot of an orphan vote, so a read at that member is served (#1709) |

### The calls of the operator, as the operator sees them

| Kind | Name | Proves |
|---|---|---|
| count | `members` | the operator reads the members |
| count | `members moving` | the operator sees a move under way |
| count | `members after a handover` | the leader runs on a later matchmaker set |
| count | `move started` | a move onto spare nodes starts |
| count | `handover started` | a handover of the matchmakers starts |
| count | `change refused: stale` | a change from a stale tag is refused |
| count | `change refused: moving` | a change while a move runs is refused |
| count | `change refused: unchanged` | a change onto the members in force is refused |
| count | `change refused: unknown member` | a change onto a node outside the pool is refused |
| count | `change refused: handing over` | a handover while one runs is refused |
| count | `retired` | a retirement ends |
| count | `retire waits: member` | a member does not retire |
| count | `retire waits: leader` | the operator asks the leader to retire, and it waits |
| count | `change unknown` | a change with no answer is judged both ways |

### The calls of the operator and of the controller, as a node answers them

| Kind | Name | Proves |
|---|---|---|
| mark | `paros-journal: a node answers the members` | a leader reports the configuration in force |
| mark | `paros-journal: a node answers a move started` | a leader starts a move as a round change |
| mark | `paros-journal: a node answers the set it believes` | a node answers a controller that publishes the set in force |
| mark | `paros-journal: a node refuses a change: stale` | a change is fenced by the tag it read |
| mark | `paros-journal: a node refuses a change: moving` | one move at a time |
| mark | `paros-journal: a node refuses a change: unchanged` | a move onto the members in force is refused |
| mark | `paros-journal: a node refuses a change: unknown member` | a move outside the pool is refused |
| mark | `paros-journal: a node refuses a change: below three nodes` | a replicated journal never moves to a set that survives no failure |
| mark | `paros-journal: a node refuses a change: a single journal` | a single journal keeps its one node |
| mark | `paros-journal: a node answers retired` | a node retires once its retirement is checked |
| mark | `paros-journal: a node answers a retire waits: member` | a member does not retire |
| mark | `paros-journal: a node answers a retire waits: leader` | a leader does not retire |
| mark | `paros-journal: a node answers a retire waits: no floor` | a node with no effective floor does not retire |
| mark | `paros-journal: a node answers a retire waits: checking` | a node retires only once every matchmaker checked it |
| mark | `paros-journal: a node answers stepped down` | a leader steps down on the order of rule 2 (#1711) |
| mark | `paros-journal: a node at its call bound refuses a call` | a node that remembers `held_calls` calls answers a new one busy (L27) |
| mark | `paros-journal: a node at its read bound refuses a read` | a node that holds `held_calls` reads or readers answers a new read busy (L27) |
| mark | `paros-journal: a node rests from its scrub` | a member leaves its disk to the journal after a scrub (`Tunables::scrub_rest`) |
| mark | `paros-journal: a node rests after a whole scrub` | a node whose store a pass found whole waits before the next pass (`Tunables::scrub_pass_rest`) |
| mark | `paros-journal: a replica rests from its scrub` | a replica leaves its disk to the journal after a scrub (`Tunables::scrub_rest`) |
| mark | `paros-journal: a replica rests after a whole scrub` | a replica whose store a pass found whole waits before the next pass (`Tunables::scrub_pass_rest`) |
| mark | `paros-journal: a node reads old records from its disk` | the core of a node waits for records below its window (`Limits::window_bytes`) |
| mark | `paros-journal: a replica reads old records from its disk` | the core of a replica waits for records below its window |
| mark | `paros-journal: a page needs records on disk` | a reader asks for records that left the memory of its learner |
| mark | `paros-journal: packets go between two pages of readers` | the votes and the commits of the writes do not wait for all readers of old records |
| mark | `journal-sim: a reader reads the journal while a program writes` | the quiet tail reads old records from hard disks beside steady small writes |
| mark | `journal-sim: a read gets its answer after the call timeout` | a read takes longer than `Tunables::call_timeout`, but its data or a disk moves, so it is answered |
| mark | `journal-sim: a store writes a file of 1 MiB` | a store has the file sizes of parosd: the other stores start a new file after 64 KiB |
| mark | `window: a fold waits for an old record` | a client writes again at an old position, and the verdict needs the record that is there |
| mark | `window: a truncation waits for old records` | a truncation keeps slots below the window, so the client table at its floor comes from the disk |
| mark | `window: a catch-up answer waits for old records` | a peer that is behind asks for slots below the window |
| mark | `window: a fold reads its own slots from disk` | a restart folds the slots that its load left on the disk |
| mark | `window: a learn heals an old record` | a damaged record below the window is learned again from a peer |
| mark | `journal-sim: a boot leaves old records on the disk` | a node restarts with more records than its window holds (`Storage::learned_window`) |
| mark | `journal-sim: an old record does not read` | a node asks for an old record that the disk damaged after the load |
| mark | `paros-journal: a new leader beats before it takes a write` | a packet ends the campaign of a node with a win, and the beat goes out before the next packet (`task/node.rs`) |
| mark | `paros-journal: a leader repeats its beat during a disk wait` | a call of the storage of a leader outlasts a tick (`Tunables::repeated_beats`) |
| mark | `paros-journal: a follower repeats its answer in a disk wait` | a call of the storage of a follower outlasts a tick (`Tunables::repeated_beats`) |
| mark | `paros-journal: a task keeps a packet that comes in a disk wait` | a packet comes while a node or a replica waits for its disk (`task::disk_wait`) |
| mark | `paros-journal: a client hears of its call in a disk wait` | a task tells the handles of the packets that it keeps that it works on them |

### Each step of a matchmaker handover (MMP §5)

| Kind | Name | Proves |
|---|---|---|
| mark | `paros-journal: handover: the operator starts one` | a controller runs the handover that the operator asks for |
| mark | `paros-journal: handover: a controller runs one on its rules` | a controller runs a handover on item M1, M1b or M2 of its rules (#1766) |
| mark | `paros-journal: handover: a chosen set gets its bootstrap again` | item M1b: a chosen set that no majority serves gets its bootstrap, when no member of the set before reports a stop that did not end |
| mark | `paros-journal: handover: a matchmaker stops` | a matchmaker of the old set freezes |
| mark | `paros-journal: handover: the stop closes at a majority` | the stop closes at f + 1 answers |
| mark | `paros-journal: handover: a stop answer comes in pages` | a frozen registry larger than `Limits::registry_page` comes in pages (M17) |
| mark | `paros-journal: handover: a bootstrap goes in pages` | a target asks the next page of a bootstrap, and it goes (M17) |
| mark | `paros-journal: handover: a target restarts the bootstrap` | a target that restarted or dropped a transfer asks its first page again (M17) |
| mark | `paros-journal: handover: a target takes the bootstrap` | a target takes the reconstructed state |
| mark | `paros-journal: handover: a target majority holds the bootstrap` | the decree opens once a majority of the target holds the bootstrap |
| mark | `paros-journal: handover: a target promises the decree` | the decree runs Phase 1 |
| mark | `paros-journal: handover: the decree proposes its target` | the decree proposes the kept target |
| mark | `paros-journal: handover: a target votes the decree` | the decree runs Phase 2 |
| mark | `paros-journal: handover: the decree adopts a prior vote` | the decree proposes the value of a prior vote, not its own (P2c) |
| mark | `paros-journal: handover: a higher promise preempts the decree` | two decrees race, and the lower one opens again above |
| mark | `paros-journal: handover: a chosen successor supersedes it` | an owner adopts a successor that another owner chose, and tells its members |
| mark | `paros-journal: handover: the successor is chosen` | the decree chooses the successor |
| mark | `paros-journal: handover: a matchmaker learns the successor` | the successor is published |
| mark | `paros-journal: handover: the successor is published` | the handover ends |
| mark | `paros-journal: handover: the owner declares a chosen set` | a controller declares the shard of a chosen set, under its generation |
| mark | `paros-journal: handover: the owner books its target` | the owner keeps every member of its target before the bootstrap leaves |
| mark | `paros-journal: handover: the owner releases the old set` | the old set keeps a quorum until a quorum of the new set serves (the durable knower) |
| mark | `paros-journal: a caller declares the handover it books` | the pool keeps as many matchmakers as a booked target before its owner declares it |
| mark | `journal-sim: handover ends after an owner reboot at the stop` | a controller that stops after the stop leaves a handover that ends |
| mark | `journal-sim: handover ends after an owner reboot at bootstrap` | a controller that stops after the bootstrap leaves a handover that ends |
| mark | `journal-sim: handover ends after an owner reboot at the decree` | a controller that stops in the decree leaves a handover that ends |
| mark | `journal-sim: a publication goes on after its owner stopped` | a controller that stops after the set is chosen, not published, leaves the publication to the next run |
| mark | `journal-sim: another controller ends a handover` | the owner changes: a controller that never chose the set ends the handover that another one stopped |
| mark | `journal-sim: two controllers run one handover, two targets` | two owners run the same handover at once with two targets, and choose one set |
| mark | `journal-sim: a handover ends after a target member is lost` | a member of the target loses its store during the handover, and the handover ends (rule 6) |
| mark | `journal-sim: a matchmaker set hands over to itself` | a set hands over to its own members, under a new generation |
| mark | `reconfigurer: a member takes the bootstrap after the first write closed` | a member of the chosen set that missed the bootstrap takes it later and serves |
| mark | `paros-journal: a node declares the shard of its registration` | each registered configuration keeps its quorum (`keep_of`), whoever leads next |
| mark | `paros-journal: a floor at every matchmaker ends a registration` | a stale campaign's registration ends once every matchmaker holds a floor above its bound |
| mark | `paros-journal: the node pool keeps a booked move's spare` | a move takes its spare from the node pool from its booking on, before its call leaves |
| mark | `paros-journal: a deposed fence node ends a booked move` | a booking of a caller that never calls again ends once no node can start its move |
| mark | `paros-journal: a node waits longer after a lost campaign` | nodes that hear no leader do not restart each other's election for ever |
| mark | `paros-journal: a moving leader declares its target` | a leader's move keeps the quorum of its target (`keep_of`) if the move times out |
| mark | `paros-journal: a node answers a move once it is registered` | the operator hears that a move started only after a matchmaker quorum registered it |
| mark | `paros-journal: a deposed leader's view is dropped` | a deposed leader never replaces the view of the leader that deposed it |
| mark | `paros-journal: a caller declares the move it books` | a booked target keeps its quorum (`keep_of`) before its leader declares it |
| mark | `paros-journal: controller: declares the move it orders` | a controller's target keeps its quorum (`keep_of`) before its leader declares it |
| mark | `paros-journal: controller: drops a late feedback` | a late answer never replaces what its sender said since |
| mark | `paros-journal: controller: a quorum of the target answers` | a controller calls a move only once all but the failures that its target tolerates answered |
| mark | `paros-journal: controller: a chosen spare takes its report back` | an answer that proves a move takes back the report that chose its spare, and the move waits (departure M12) |
| mark | `paros-journal: a lost node answers it is lost` | a node whose store is lost answers the controller that it is lost |
| mark | `paros-journal: a lost matchmaker answers it is lost` | a matchmaker whose store is lost answers the controller that it is lost |
| mark | `paros-journal: a floor ends the shard of a registration` | the protection of a registration ends once a floor passes its ballot |
| mark | `paros-journal: handover: a node learns the set it is told` | a node learns a set that no refusal named to it, a steady leader too (#1762) |
| mark | `paros-journal: handover: a reply of another phase is ignored` | a late reply changes nothing |
| mark | `paros-journal: handover: a wait for a dead member ends` | a handover that only a dead member can end is given up |
| mark | `paros-journal: handover: a stale member learns the set` | a member that missed a publication learns the set when it refuses a stop, so the stop can close |
| mark | `paros-journal: handover: a stop tells the set a member serves` | a stop that meets a member of the chosen set tells the other members of that set |
| mark | `paros-journal: handover: a stop tells the set in a feedback` | a stop tells the chosen set that a feedback shows, before a refusal names it |
| mark | `paros-journal: handover: a frozen gc answer waits` | a node whose gc meets a frozen set waits for the controller |
| mark | `journal-sim: the operator hands the matchmakers over` | the operator asks for a handover |
| mark | `journal-sim: the matchmakers handed over` | the leader reaches the new set |

### Each rule of the journal controller (paros-controller)

| Kind | Name | Proves |
|---|---|---|
| mark | `paros-journal: controller: steady` | a whole journal gets no order |
| mark | `paros-journal: controller: order a move onto a spare` | rule 14: a silent member is replaced by a spare |
| mark | `paros-journal: controller: order a retirement` | rule 6: a node that left retires |
| mark | `paros-journal: controller: order a step down` | rule 2: the leader steps down above a ballot outside (#1711) |
| mark | `paros-journal: controller: run a matchmaker handover` | items M1 and M2: a stopped set is finished, a stuck member is replaced (#1766) |
| mark | `paros-journal: controller: heal the matchmakers with no leader` | rule 1: item M2 runs with no leader, which a stuck member can be the cause of |
| mark | `paros-journal: controller: heal the matchmakers for a campaign` | rule 2: item M2 runs under a campaign above the leader, which can wait for a stuck member |
| mark | `paros-journal: controller: publish the set to a matchmaker` | item M3: a matchmaker that missed the publication is told the set (#1727) |
| mark | `paros-journal: controller: publish the set to a node` | item M3: a node that believes an older set is told the set (#1762) |
| mark | `paros-journal: controller: hold, no leader` | rule 1: no fresh leader, no order |
| mark | `paros-journal: controller: hold, the leadership moves` | rule 2: a higher ballot, no order |
| mark | `paros-journal: controller: hold, the matchmakers` | rule 3: the matchmakers are not a majority, no order |
| mark | `paros-journal: controller: hold, the leader is behind` | rule 3: a matchmaker holds a newer configuration than the leader, no order |
| mark | `paros-journal: controller: hold, unsettled` | rule 8: a recovery is open, no order |
| mark | `paros-journal: controller: hold, gc not effective` | rule 9: an old configuration is in force, no order |
| mark | `paros-journal: controller: hold, no spare` | rule 10: no spare, no order |
| mark | `paros-journal: controller: hold, the target loses a column` | rule 13: a grid configuration with the spare has a column with no fresh Phase-2 quorum, no order |
| mark | `paros-journal: controller: hold, phase 1 lost` | rule 4: the fresh members are no Phase-1 quorum, no order |

### Moves, wipes and retirements, as the workload and the shards see them

| Kind | Name | Proves |
|---|---|---|
| mark | `journal-sim: the operator moves the journal` | the operator moves the journal onto spares |
| mark | `journal-sim: the operator names no lost node` | the operator gives up a move that would name a lost node |
| mark | `journal-sim: a wipe is seen during a move` | the fault engine wipes a node while the journal declares a move |
| mark | `journal-sim: every learner of a slot loses its disk` | each node that learned a slot loses its disk, and the journal keeps the slot from its votes |
| mark | `journal-sim: the only two learners of a slot lose their disks` | a configuration that outlives two failures keeps a slot that two lost nodes alone learned (#1968 (the floor point uses f = 1)) |
| mark | `journal-sim: a move waits for members that lag` | a move does not end while too few of its members learned the log (#1962 (GC forgets the learners of the prefix)) |
| mark | `journal-sim: the nodes that did not lag lose their disks` | after a move onto nodes that lagged, the nodes that did not lag lose their disks, and the journal keeps every slot |
| mark | `journal-sim: a node unaware that it left is not taken back` | a member loses its disk, and the journal moves off it onto another node than one that left and still says that it is a member (departure M12) |
| mark | `journal-sim: a call is sent again` | a client sends a call again |
| mark | `journal-sim: an unfenced write waits on its ticket again` | a write under no leader sent again after Unknown under its ticket lands once |
| mark | `journal-sim: every writer of the quiet tail is answered` | many writers write at once after the faults stop, and each one sees its writes acknowledged |
| mark | `journal-sim: the journal healed after a wipe` | the controller heals a wiped member onto a spare |
| mark | `journal-sim: no spare is left after a wipe` | a wiped seed uses its last spare, and the journal still serves |
| mark | `journal-sim: a member that works must leave` | a program asks a member that works to leave the journal, while no member is lost and two spares stay |
| mark | `journal-sim: a controller replaces a member that works` | rule 15: every member answers, and a spare takes the place of the member that must leave |
| mark | `journal-sim: a matchmaker that works must leave` | a program asks a matchmaker of the set in force to leave, while two spare matchmakers stay |
| mark | `journal-sim: a spare matchmaker must leave` | a program asks a spare matchmaker to leave, while two other spares stay |
| mark | `paros-journal: controller: release a matchmaker that left` | item M5: the set in force is whole, and a matchmaker that left serves no set that counts |
| mark | `paros-journal: a matchmaker that leaves ends on a release` | a matchmaker that the program wants out and that serves no set that counts ends its task |
| mark | `journal-sim: the operator retires a spare` | an operator takes a spare out of the journal, while no member is lost and another spare stays |
| mark | `journal-sim: a node retired` | a node that the operator retires stops for good |
| mark | `journal-sim: a node that left is booked again` | a node that left is a spare again, voted or not (departure M3) |
| mark | `paros-journal: a node refuses a blank storage` | a wiped node never runs under its id |
| count | `wiped` | moonpool wipes the disk of a node |
| mark | `journal-sim: a lost node's machine joins under a new id` | the machine of a lost node joins the journal again as a new node under a new id |
| count | `joined` | a new node joins the pool of the journal |
| mark | `paros-journal: a node admits a node that announced itself` | a node that knows no leader, or a spare, tells the nodes it knows where it is, and they admit it to their pool |
| mark | `paros-journal: a node passes an announcement on to the leader` | a node that does not lead passes a new node's announcement on to the leader it knows |
| mark | `paros-journal: a task that hears no node asks the matchmakers` | a client or a batcher that hears no node asks the matchmakers where the members are |
| mark | `paros-journal: a controller tells a task whom to contact` | a controller passes the feedback of the matchmakers on to a task that hears no node |
| mark | `paros-journal: a matchmaker tells a task where a member is` | a client or a batcher learns a member that joined later from a matchmaker |
| mark | `paros-journal: a node that knows no leader asks the matchmakers` | a node that knows no leader asks the matchmakers where the members are |
| mark | `paros-journal: a matchmaker tells a node where a member is` | a node that asked learns a member that joined later from a matchmaker |
| mark | `paros-journal: a matchmaker tells a node where a matchmaker is` | a node that asked admits a matchmaker that joined later to its pool |
| mark | `journal-sim: a lost matchmaker's machine joins under a new id` | the machine of a lost matchmaker joins the journal again as a new matchmaker under a new id |
| count | `matchmaker joined` | a new matchmaker joins the matchmaker pool of the journal |
| mark | `paros-journal: a controller learns a new matchmaker` | a matchmaker that joined under a new id announces itself, and a controller learns where it is |
| mark | `paros-journal: a matchmaker tells a task where a matchmaker is` | a task learns where a matchmaker that joined later is from the set that names it |
| mark | `paros-journal: a node admits a matchmaker that joined later` | a node told of a set that names a matchmaker that joined under a new id admits it to the matchmaker pool of its core |
| mark | `journal-sim: the operator names no lost matchmaker` | the operator gives up a handover whose target names a lost matchmaker |
| mark | `journal-sim: a matchmaker loses its disk` | moonpool wipes a matchmaker, and the owner replaces it with a spare |
| mark | `journal-sim: a matchmaker is wiped while a set is published` | the fault engine wipes a matchmaker while the old and the new set are both declared |
| mark | `journal-sim: a matchmaker store refused on damage` | a matchmaker whose store refuses on damage is lost, and the owner replaces it |
| count | `matchmaker lost` | a matchmaker loses its store, wiped or damaged |
| count | `disk failed` | a task whose disk fails a call stops, and its process crashes and restarts (fsyncgate) |
| mark | `journal-sim: a failed disk hangs past the I/O time limit` | a task whose disk hangs stops at the time limit of one storage I/O, and its process restarts onto a replacement disk |
| count | `disk failed under a task` | moonpool fails the disk of a process that runs a task: its calls park until the process reboots onto a replacement disk |
| count | `disk full under a task` | a write finds the disk of a process that runs a task full (ENOSPC) |
| mark | `journal-sim: a task stops on a full disk` | a commit of a task finds no room on its disk: the task stops, and its process crashes and restarts |
| count | `seed with many wiped processes` | a seed loses more than one process |
| count | `shard move started` | a move reaches the simulation as a shard move |
| count | `shard move done` | a shard move ends |
| count | `shard faults refused` | the fault engine refuses a fault that would take a shard below its rule |
| mark | `journal-sim: a leader declares a prior configuration` | the declared check reads a leader whose garbage collection of a move is not effective |
| mark | `journal-sim: a node store refused on damage` | rot that the fault engine allowed loses a node's state, and the journal heals onto a spare |
| mark | `journal-sim: a read or a commit of a store refuses on damage` | a record of a store that runs loses its entry and its hint record: the read or the commit that needs it refuses the store, before any load |
| mark | `journal-sim: a node boots with a faulty record` | rot keeps the ballot of a vote or the slot of a learned record and loses its value: the node reports a faulty entry and heals it from its peers (CTRL) |
| mark | `journal-sim: every node holds a faulty slot at once` | helical damage: each node of the configuration in force holds a faulty slot at the same time, each slot keeps a majority of clean copies, and the journal heals after the faults stop (#1765) |
| mark | `phase1: a fresh leader heals a faulty chosen slot from its promise quorum` | a faulty entry is repaired in place by a new leader (rule 8) |
| mark | `learn: a learn heals a faulty learned record` | a faulty learned record is written again by a later learn (catch-up, a Chosen or a Phase 1 heal) |
| mark | `journal-sim: a sealed state outgrows the metainfo` | the client table of a journal has no bound: a truncation seals a table larger than a metainfo block, and the node store keeps it |
| mark | `journal-sim: a node boots with a damaged sealed state` | rot of the sealed state loses the base of a replica and no vote: the node boots with no floor |
| mark | `journal-sim: a sealed state is ahead of its metainfo` | the sealed state holds a floor that the metainfo does not, as after a crash that kept the entry of a batch and lost its metainfo: the node takes the floors that the entry proves |
| mark | `journal-sim: a node boots with a vote above its stored promise` | a crash keeps a vote of the last batch and loses its metainfo: the vote proves its promise |
| mark | `journal-sim: a peer heals a damaged sealed state` | a node that lost its sealed state takes it again from the trim point of a peer |
| mark | `journal-sim: an older sealed state ends no damage` | a node that lost its sealed state took an older one from a peer that lags: the state goes beside the damaged entry, and the node does not report its store whole (#2068 (an older state ends the damage)) |
| mark | `journal-sim: learned slots end the loss of a state` | a node that lost its sealed state holds an older one, and learned every slot from there up to the lost floor: its store is whole again with no new truncate |
| mark | `journal-sim: a scrub writes the base of a node again` | a node that lost its sealed state learned every slot below the lost floor with no new truncate: the scrub of its store ends the damage |
| mark | `journal-sim: a node boots from a base that lost its metainfo` | a node learned every slot below the floor of its damaged state, and a crash stopped the scrub that wrote the base again after the entry and before the metainfo: the node boots from that base, with the slots above it (#2104 (an old base above cleared slots)) |
| mark | `journal-sim: an old base reads well again above cleared slots` | a node went on from an interim state while its base read damaged, and it cleared slots; then the base reads well again, and the node still boots from the interim state (#2104 (an old base above cleared slots)). Only the runs that aim at it get there |
| mark | `journal-sim: the journal healed after a damage` | the journal settles after rot lost the state of a node |
| count | `damaged` | a node that lost its state to rot never runs again under its id |

### The recording wrappers: the judges of the votes, of the stores and of the quiet tail read them

| Kind | Name | Proves |
|---|---|---|
| mark | `links: the clocks of a node stand still while its data moves` | a node waits for a peer while large data moves on the link: it counts no tick, and sends nothing again (#2331 (large writes on a slow link)) |
| mark | `paros-journal: a wait does not count the time while data moves` | a call, a batch or a read waits while its data moves, and that time is no silence |
| mark | `paros-journal: no second copy of a page while the first moves` | a peer asks again for a page that is still on its way, and gets no second copy |
| mark | `paros-journal: a client hears that its call is on its way` | the task that holds a call tells the client that its data moves, so that the client does not give up |
| count | `store batch durable` | the store of a node returns for a batch |
| count | `store read` | a node reads its store back at a boot |
| count | `matchmaker store batch durable` | the store of a matchmaker returns for a batch |
| count | `matchmaker store read` | a matchmaker reads its store back at a boot |
| count | `boot` | a node boots from its disk |
| count | `promise` | a node makes a promise durable |
| count | `vote` | a node makes a vote durable |
| count | `promise sent` | a node sends a promise |
| count | `vote sent` | a node sends a vote |
| count | `node report` | a node reports its state to the judge of the quiet tail |
| count | `matchmaker report` | a matchmaker reports its state to the judge of the quiet tail |

# The calls of the journal library

This section describes `paros-journal` as it is today (stage 1 of the journal plan), not the
target of the service. It says what each call of `paros_journal::handle::Handle` promises,
each refusal, and what "no answer" means for the caller. The rustdoc of `handle.rs` and
`wire.rs` holds the same facts at each type; the example `crates/lib/paros-journal/examples/journal.rs`
makes every call and asserts its answer. The limits of this version are in `known-limits.md`, "The journal library".

## How a call travels

A write, an append, a set leader and a truncate are requests of the client table
(Compartmentalized Paxos §3.3). The handle sends each one to a batcher, or to the node that
leads as far as it knows, and sends the same request again, under the same client and request
id, after `Tunables::resend` of silence. The client table runs a request once and answers
each copy with the outcome of the first run. After `Tunables::call_timeout` of silence, the
request ends as `CallError::Unknown`. The rest of this part tells how an operator call travels.

A handle sends a call to one node and waits for the answer, up to `Tunables::call_timeout`
(3 s by default) of silence for the whole call. Silence is the time in which no data moves
for the call: a large value on a slow link, or on the slow disk of a node, does not end it (D22 of `paper-departures.md`). It first asks the node that applied its last call, the
node that a hint named, or the node after one that did not answer.

- A node that does not lead answers `NotLeader`, with the node that it believes leads, if it
  knows one. It proposed nothing. The handle waits one beat and asks the hinted node. When
  there is no hint, or the hint names the node that answered, it asks the next node of the
  pool. A hint that names no node of the journal sends it to the first node of the pool.
- Any other answer ends the call.

Only `retire` goes to one named node: the node that retires. It follows no hint.

A call that left for a node and got no answer in time ends as `CallError::Unknown`. The handle
**never sends that call again**, to that node or to another one: the call may be applied
later, or never, and only the program knows if a second copy is safe. The handle also answers
`Unknown` in two other cases, where the call may have been applied too:

- The node answers `Lost`: the slot that it proposed the call at holds another command, and
  it lost its leadership there. The network may still deliver a copy of the call to another
  node (next part), so the handle cannot prove that the call never applies.
- The answer to a write names another position than the call asked for. It is not the
  answer to this call.

`CallError::Unexpected` is an answer that does not fit the call. A correct journal never sends
one.

## A call that comes two times

The network delivers a packet at most once, like a TCP connection, and a handle never sends an
operator call again under the same id. As defence in depth, a node takes only the first copy of a call (by
the address of the sender and the id of the call), and remembers it for `Tunables::pending_ticks`
beats (200 beats, 10 s by default). A restart forgets it. A copy that comes later still changes
no record: a write names its position, a set leader is a compare-and-set, and a truncate never
trims past the end its caller saw. But the copy can apply after the node refused the
first one, so a caller can see a refusal of a call that took effect (`known-limits.md`, L25). A handle draws
the id of its first call at random, so a handle that restarts at the same address does not reuse
the ids of its earlier run.

## The four calls

An answer or a refusal that carries a `JournalView` (the writer, `first_seq`, `next_seq`) shows
the journal as it judged the call.

**`write(leader, seq, records)`** appends `records` at `seq` under the writer `leader`. The
journal takes the whole write or none of it. A node answers once the slot of the write is
chosen and applied.

| Answer | What it means |
|---|---|
| `Ok(Written { duplicate: false })` | The records are at `[seq, seq + count)`. |
| `Ok(Written { duplicate: true })` | The journal took this write at `seq` before: the same writer uuid and the same records. Nothing moved. This is the answer to a write sent again after `Unknown`, also after another writer took over or the writer released the journal. |
| `Refused(view)` | Below `next_seq`: the write taken at `seq` has another writer uuid or other records. At or above `next_seq`: `leader` is not the writer, `seq` is not `next_seq`, or the write is empty. Nothing moved. |
| `Truncated(view)` | `seq` is below `first_seq`. Those records are gone, so the journal cannot tell if it took this write. Read the tail to decide. |
| `TooLarge` | The write has more records than `Tunables::write_records` or more bytes than `Tunables::write_bytes`. The handle refuses it before it sends, and every node refuses it too. Split the write. |
| `Unknown` | See above. To find out, send the same write again at the same `seq`. `duplicate: true` says that the first copy was taken. `duplicate: false` says that it was not, and this copy is taken now. `Refused` with `next_seq` above `seq` says that another write took the position; with `next_seq` equal to `seq`, that `leader` is not the writer any more. `Truncated` says that the position is gone: the journal cannot tell. |

**`append(records)`** appends `records` at the next position of a journal that has no writer
(`view.leader` is `None`): anyone may append then. The answer names the position. The log does not deduplicate: only the client table runs a request
once. So a caller that sends the same records again in a new call after `Unknown` can write them
two times.

**`append_ticket(records)`** is the same write as a `Ticket`, which the caller can wait for
again. `write_ticket(leader, seq, records)` gives the ticket of any write: a write under the
unset uuid that names a position is taken at the next position too, so it needs a ticket the same
way. Each `Ticket::wait` sends the same request under the same client and request id, so the
journal runs the write at most once, however many times the caller waits; a wait after the write
ran gets the outcome of that run. The client takes no other request until the last clone of the
ticket drops. A caller that must not write its records two times waits on the ticket again
after `Unknown`, until it gets an answer.

| Answer | What it means |
|---|---|
| `Ok(Written { duplicate: false })` | The records are at `[seq, seq + count)`. |
| `Refused(view)` | A writer leads the journal (`view.leader` names it), or the write has no record. |
| `TooLarge` | As for `write`: nothing was sent. |
| `Unknown` | No reply in time. The write may land later, or never. Wait on the ticket again. |

**`read(from, max)`** reads at most `max` records from `from`, at a linearizable point: the
view and the records hold every write that the journal took before the call. The handle is the
client reader of a leaderless read (Compartmentalized Paxos §3.4): it asks a node for its read
basis, asks a row of the basis's acceptors for their vote watermarks, and sends the read with the
page it asks for to one node at the maximum. That node answers the page once its replica executed
the index. While no page comes, the handle asks one more node each `resend` period, under a new
token, and takes the first page of any of them until the call ends: a node on a slow disk
needs time to read old records. A node that is busy, or whose log no longer holds
the records, says so, and the handle asks the next one after one tick. It asks in turn a member of
the read basis, of the newest reconfiguration and of the newest registration that a matchmaker
named, then the spares and the lost nodes. A page holds at most the records and
the bytes that one write may hold, so a short page is not the end of the journal: read on from
`from + records.len()` until `view.next_seq`.

| Answer | What it means |
|---|---|
| `Ok(Page)` | The records from `from`, and the view at the point of the read. |
| `Truncated(view)` | `from` is below `first_seq`. |
| `Unknown` | No node served the read in time. A read changes nothing: ask again. |

**`set_leader(new, old)`** makes `new` the writer if `old` is the writer now. It is a
compare-and-set, and `None` is a value of both. A journal starts with no writer, and anyone
appends to it. `set_leader(Some(uuid), None)` claims it, `set_leader(Some(uuid), Some(other))`
takes it over, and `set_leader(None, Some(uuid))` releases it: anyone appends again. So a journal
changes between one writer and many at any time.

Draw a new uuid for each claim. `None` comes back with each release, so a claim sent again in a
new call can win after a release that the caller did not see.

| Answer | What it means |
|---|---|
| `Ok(view)` | `new` is the writer, or nobody is when `new` is `None`; `view.next_seq` is where the journal continues. |
| `LeaderRefused(view)` | `old` is not the writer, `new` already is, or `new` is the unset uuid. `view.leader` names the writer. |
| `Unknown` | The call may still win, now or later. Send the same call again only through the same handle, with no other call in flight: both then use one client of the client table, so once the second one ran, the first never does. Through another handle, read the view and draw a new uuid. For a claim, `LeaderRefused` with `view.leader == new` says that the first one won. For a release, `LeaderRefused` says that `old` does not lead any more: the release won, or another writer took over. |

**`truncate(leader, up_to, seen)`** lets every record below `up_to` go, under the writer
`leader` (the unset uuid while the journal has no writer: anyone truncates it then), but none at
or above `seen`, the `next_seq` of the latest view that the caller saw.
At apply, `first_seq` rises to `min(up_to, seen, next_seq)` and never falls.

| Answer | What it means |
|---|---|
| `Ok(view)` | The truncate applied. `view.first_seq` can be higher than asked, when an earlier truncate went further. |
| `TruncateRefused(view)` | `leader` is not the writer. Nothing moved. |
| `Unknown` | Read the view: `first_seq` tells how far the journal is trimmed. A copy that applies later trims nothing written after `seen`. |

## The calls of an operator

An operator uses the same handle. A move and a handover are each a compare-and-set on what the
operator read, as the node or the controller that answers knows it, so a call that is repeated
is refused.

**`members()`** returns the configuration in force as the leader reports it (`Members`: its
ballot `since`, its nodes, the pool, the matchmaker set that it believes in force, and whether
a move is not done). The leader does not run a handover, so it cannot say whether one runs. `Unknown` means that no leader answered in time.

**`reconfigure(since, members)`** moves the journal onto `members`, nodes of the pool, if the
configuration in force is still the one bound to `since`. It returns the ballot of the move
once a matchmaker quorum registered it: a leader that a later leader deposed never answers,
since its move cannot take effect. The move is done when `members()` reports `members` bound to that ballot or a later one, and
`moving` is false. The journal serves no write until it leads again on the new configuration.
A set of one or two nodes survives no failure, so a replicated journal moves only onto three
nodes or more; a single journal, chosen by a first configuration of one node, keeps that node.

**`hand_over_matchmakers(generation, matchmakers)`** asks a journal controller, the one owner of
the matchmaker set (#1766), to replace the set of `generation` with a set from the matchmaker
pool; the handle asks each controller of `JournalConfig::controllers` in turn until one
answers. It returns the generation that it replaces, and it is done when `members()` reports a
later generation. A target equal to the set hands the set over to itself. The journal serves
writes during a handover. Both calls are refused with a `ChangeRefusal`; nothing changed:

| Refusal | Call | What it means |
|---|---|---|
| `Stale` | both | The configuration in force is not bound to `since`, or the set that the controller sees in force is not of `generation`. Read `members()` again. |
| `Unchanged` | move | The new configuration is the one in force. |
| `UnknownMember` | both | The list names a member outside its pool, or is longer than the pool: the handle refuses it before it sends (as it refuses `retire` of a node outside the pool). A node refuses an empty list, and a configuration that the core cannot build or that changes the size of a replica tier (the journal builds none): on a grid journal, a list whose size the grid does not tile (`rows * cols` nodes, `JournalConfig::configuration`). |
| `Moving` | move | The last move is not done. One move runs at a time. |
| `Retired` | move | The matchmakers hold a node of the new configuration retired. |
| `Unproven` | handover | The controller has no fresh feedback that shows the set in force (it just started). Ask again after a beat. |
| `RoundExhausted` | move | The round counter ran out. No run of this journal reaches it. |
| `HandingOver` | handover | The controller runs a handover. One runs at a time in each controller. |
| `Replication` | move | A replicated journal never moves to fewer than three nodes, and a single journal (`Replication::Single`, a first configuration of one node) never moves. Every node gives the same answer. |

`Unknown` means that the move or the handover may start later, never, or that it is under way
or done: read `members()`.

**`retire(node)`** asks `node` itself to stop for good. It retires once no configuration in
force names it, it heard a garbage-collection floor above every configuration that named it,
and every matchmaker of the set in force agreed that no later registration names it. A
matchmaker that agrees refuses every later configuration that names the node: once the node
answered that it retired, a move that names it never takes effect (it is refused `Retired` or
gets no answer). The caller never names a node that it asked to retire and that did not answer
so.

| Answer | What it means |
|---|---|
| `Ok(())` | The node retired and its task stopped. |
| `RetireWaits(Member)` | The node is a member of the configuration that it believes in force. |
| `RetireWaits(Leader)` | The node leads. |
| `RetireWaits(NoFloor)` | The node heard no floor at which it may retire yet. |
| `RetireWaits(Checking)` | The node asked the matchmakers. Once every matchmaker of the set in force agreed, the node retires by itself at its next beat, with no further call. A matchmaker that is down delays the retirement until a handover replaces it (item M2 of `paros-controller`, or an operator). |
| `ChangeRefused(UnknownMember)` | `node` is not a node of the pool. The handle refuses the call before it leaves. |
| `Unknown` | The node may have retired. A retired node runs no more, so it answers nothing, and each later call is `Unknown` too. This is the usual end after `Checking`. |

The journal controller (`task::run_controller`) sends the same changes, and three calls that the
handle does not offer: `StepDown` to the leader (rule 2), `Publish` to a node that believes
an older matchmaker set (item M3), and `Adopt` to a node whose campaign configuration no
matchmaker quorum takes while no leader stands, or while rule 2 holds on `LeadershipMoves`
(rule 1b): the node takes the registered
configuration of the call, bound to its ballot, and answers `Adopted`, or `ChangeRefused` with
`Stale` (it left the controller's view), `Retired` or `UnknownMember`. It runs each matchmaker handover itself (items M1 and M2)
(`journal-controller.md`). A controller persists nothing, so a restart costs only time: its next run draws a new
run id for its decree ballots.

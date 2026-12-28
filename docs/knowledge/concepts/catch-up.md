# Catch-up

Group: Kernel. Status: verified 2026-10-31.

A node that missed a `Commit` (and often its `Accept`) has a hole in its chosen prefix. The
leader sends an `Accept` one time and never again, so nothing would ever fill that hole. **Catch-up**
fills it: a node that learns it is behind asks a peer to replay the decided slots, and a node
behind a peer's compaction floor jumps to that floor (`Message::TrimmedTo`). In paros catch-up is
a **pull**, triggered by the leader's beat, with a push in the other direction for a leader that
lost its chosen index.

## 1. Problem

[PML §4.2]: "A catch-up mechanism lets lagging replicas catch up." A replica can lag because it
was down, partitioned, or lost a `Commit`. It cannot apply past the first slot it does not know
is chosen, so one lost message freezes its whole prefix. Two harder cases:

- The slots it needs are **compacted** on every peer. Entries cannot help; it needs the state at
  the floor ([PML §5.5], [PMMC §4.2]: a lagging replica fetches a snapshot).
- The **leader** is the one behind: its relaxed chosen index was lost in a crash, so its beat
  advertises a stale value and no follower thinks it is behind.

## 2. Model

The Multi-Paxos model ([multi-paxos-log.md](multi-paxos-log.md) §2). A chosen slot is
immutable: any holder serves the same `(ballot, command)`, so the source of a replay does not
matter.

## 3. Roles and state

| Role | State | Durable? |
|---|---|---|
| Requester | its chosen index, its first unchosen slot | the chosen index is relaxed |
| Requester | `pull_beats`, `pull_index`: how long it has pulled at one chosen index | no |
| Requester | `CatchUp::heard` (the highest chosen index a beat told of) and `CatchUp::newest` (the highest slot it asked from) | no |
| Server | its chosen map, its floor (`first_slot`), the journal state below its floor (`journal_base`) | the records and the floor are durable |
| Server | `HeldPoints`: the trim point that each learner gathers, and the journal state at each one below the floor | no |

## 4. Normal flow

1. The leader sends a beat each `HEARTBEAT_TICKS` with its `commit`, its contiguous chosen
   index.
2. A follower compares it with its own chosen index (`on_heartbeat`,
   `paros-consensus/src/node/replication.rs`), in **both** directions:
   - **Behind** (`commit > ci`): `pull_gap` sends a `CatchUpRequest` from its first unchosen
     slot to the beat's sender, unless a page came since the last beat that says that more is on
     its way (`CatchUp::heard_beat`). It pulls at most once in one batch: the beats that queued
     behind a slow disk reach it in one batch, and any request of that batch (a pull, a page, a
     broadcast) is the pull of the batch.
   - **Ahead** (`commit < ci`): it pushes the sender what the sender lacks (`serve_catchup` from
     `commit + 1`).
3. The server answers from its own chosen prefix (`serve_catchup`,
   `paros-consensus/src/node/catch_up.rs`): at most `CATCHUP_BATCH` = 64 contiguous decided slots,
   each with its choosing ballot, in one `CatchUpResponse`. The page stops before the command
   that would pass the byte budget `Limits::page_bytes` (no budget by default); the first one
   always goes in. When the budget cuts a page, the next page follows in a `CatchUpResponse` of its
   own, so one answer carries up to 64 slots in all, in at most `CATCHUP_ANSWER` (32) pages and
   `CATCHUP_ANSWER_BYTES` (1 MiB). The page that ends the answer names the slot that the request asked from (`ends`).
4. The requester learns each entry (`on_catchup_response` → `mark_chosen`) and walks its prefix
   on. When an answer ends, the requester holds the slot that it asked for, and a beat told of a
   higher chosen index, it asks the same peer for the next slots at once (`CatchUp::asks_more`,
   #2178), so a long backlog drains at the pace of the answers. Only the end of an answer to the
   newest request asks: two answers can overlap, for example after a stalled repair asked too, and
   the end of the older one asks nothing. So at most one such request is in flight between two
   beats (`overlapping_answers_keep_one_chain_of_requests`), and while each beat finds a new page, no
   page crosses two times (`a_beat_inside_an_answer_asks_for_nothing`). When the rest of an answer is
   lost, the second beat after the last page pulls again. A replica of the tier does the same.

```mermaid
sequenceDiagram
    participant L as Leader (chosen to 9)
    participant F as Follower (chosen to 5)
    L->>F: Heartbeat(commit = 9)
    Note over F: commit 9 > ci 5: pull_gap
    F->>L: CatchUpRequest(from 6)
    L->>F: CatchUpResponse(6..=9, each with its ballot)
    Note over F: mark_chosen 6..9; walk the prefix
```

Catch-up is **not** gated on the beat's ballot: it learns immutable chosen history, not
leadership (the `on_heartbeat` comment).

## 5. Recovery flow

- **Below the floor.** A request below the server's floor gets `Message::TrimmedTo { point,
  state }`: the trim point and the journal state its log folded to below it, no bytes and **no
  ballot**. The requester jumps (`on_trimmed_to`): it raises its floor to `point`, marks
  everything below chosen, takes the state if its own fold is behind. The walk and the next
  catch-up continue from `point`. **The promise does not move** (#180): a trim point says nothing about a ballot.
  For the same reason a leader or candidate of a matchmaker deployment that jumps past its chosen
  prefix and past its acceptor floor becomes a follower (`end_past_floor`, `node/learn.rs`). A member
  then campaigns after two ticks with no leader (`SOON_TICKS`), not after its election timeout: its
  followers may still wait for its beats. A live leader of a later ballot beats within that time and
  stops its clock.
- **A client table larger than one page.** The journal state carries the client table, which
  grows with the clients that ever sent a request. A `TrimmedTo` carries at most
  `Limits::table_page` rows of it, from the cursor `start` up to the first client of the next
  page, `next`. One request brings up to `Limits::table_answer` (32) pages, `TABLE_PAGE` (4,096) rows in
  all: small pages do not cost one round trip each. The requester gathers the pages of one point
  (`CatchUp::take_page`). When an answer ends (`Page::Ended`), it asks the peer that sent the
  last page for the next ones (`CatchUpRequest::table_from`). It takes a page from any peer,
  since the pages of one point are the same everywhere, and jumps only with the last one.
  A beat makes a leader pull nothing, and a push always starts at the first page. So when
  the leader holds every page that a push can bring and still waits for a later one, the push makes
  it ask that peer for the later page, at most once in one batch: the retry of a lost request.
  It keeps a page that comes before its turn. A duplicate or a page of a lower point is ignored;
  a later page of a higher point drops the held pages and
  asks for the first page (#1874 (bound the client table)). The only peer at the held point can
  be lost for good: after `Limits::table_patience` answers (32) of lower points with no page of
  the held point, the learner drops the held pages and gathers the point that its peers serve.
- **A floor that moves while a table crosses.** Each truncation moves the floor of the server. A
  server that always answered at its floor would make the learner start again from the first page
  each time, for ever when the clients truncate faster than the table crosses. So a server holds
  the trim point that it answered a learner with (`HeldPoints`), and the journal state there, until
  the learner needs a slot at or past that point. The learner jumps to it, then asks for the next
  one, the floor of that moment, so its watermark rises. A learner that asks for no later page for
  `HOLD_TICKS` (200) ticks loses its point. This also ends the case where each peer holds another
  point for one learner, and the learner goes from one to the other with no table whole.
- **A stalled pull.** If the pulls at one chosen index outlast one election timeout (at least
  `PULL_FALLBACK_BEATS` = 3 beats), the follower broadcasts the request to the whole pool, and any
  holder serves it (#641, commit `c1df74f`).
- **A leader with a stale chosen index.** A follower that is ahead replays the prefix to the
  leader. The leader then advertises the true prefix, and the followers that are behind pull.
  A replica of the tier only reports its watermark, so on a matchmaker deployment
  a leader that is behind it pulls one page for each report (`on_chosen_watermark`, `node/watermark.rs`),
  and a page that answers no beat of its own asks for no next page while it leads.
- **No leader.** A node whose election timer fires broadcasts a `CatchUpRequest` next to its
  `Prepare`s (`start_phase1`, `paros-consensus/src/node/election.rs`). It heals even if the election
  is lost.
- **Below the acceptor floor.** An acceptor drops its votes below the floor point (the watermark
  that `f + 1` learners reported durable), so no round can recover a slot there. A log that stalls
  below its acceptor floor broadcasts its `CatchUpRequest` to every node and replica
  (`tick_recover`, `node/recover.rs`), and a leader ignores a `Recover` below its floor.
- **Records that are only on disk.** A server keeps only its recent records in memory
  ([truncation](truncation.md) §4, the window). For a request below its window it notes the request,
  one for each peer and 64 at most (`OldPulls`), and answers when its driver has read the records.
  The driver reads as many bytes as one whole answer holds (`Limits::answer_bytes`): with the bytes of
  one page, the learner would pay a disk read and a round trip for each small page. An answer
  that starts on disk ends before the first record that is not in memory, and the learner asks for the rest.
- **A server with a hole.** A server whose own chosen record is faulty stops its page **at** the
  hole, never past it: a page with a silent gap would claim a range it does not cover. Another
  peer, or a trim point, serves past it.

## 6. Why it is safe

Every replayed entry is chosen, so it is durable on a Phase-2 quorum and it is the only value
that slot can ever have. Learning it from any holder is the same as learning it from a `Commit`
(the `serve_catchup` doc). The server sends only its contiguous chosen prefix, from at or above
its floor, and asserts it (`"catch-up is served from inside the chosen prefix"`, `"a catch-up
page is contiguous"`).

A trim-point jump is safe because everything below a floor is chosen and compacted on the node
that sent it. The jump moves the floor and the chosen index, never the promise, so the node's
Phase-1 answers stay what they were (`"a trim-point jump never moves the promise"`).

## 7. Liveness

- A follower behind a live leader catches up at the pace of the answers: each answer that
  ends below the beat's commit asks for the next one. A lost page inside an answer costs one more
  request, and the pages after it cross again. After a lost first page, end or request, the second
  beat after the last page that came is the retry; pages of an older answer count too. A beat
  that a request of its own batch made silent is retried by the first beat of the next batch.
- A follower whose path to the leader is dead still catches up from any peer after the
  fallback (#641). The beats of that leader do not end the chain with the peer that answers.
- A leader behind its followers catches up through the push.
- With no leader, the election timer's broadcast is the repair.
- A learner below the floor jumps after the round trips of one client table, however often the
  floor moves (`a_client_table_crosses_while_each_round_trip_moves_the_floor`), when one round trip
  takes less than `HOLD_TICKS` (200) ticks.

## 8. Costs

- One request for each answer of at most 64 slots, in one page, or in several when `page_bytes` cuts
  them; a backlog of `k` answers takes about `k` round trips, plus one or two beats for each lost end. The
  garbage collection of an old configuration waits for `f + 1` learners that hold the prefix, so a
  slow catch-up also makes a move slow (#2189).
- A trim-point jump costs one message and no bytes: the journal state is a small fold (paros
  runs no application, #186), not a snapshot of user data.
- While a learner gathers a client table of several answers, its server can keep one more journal
  state in memory: at most one for each such learner, for 64 learners at most (`HELD_LEARNERS`).
- At most one request for the next slots is in flight between two beats: only the end of the newest
  answer asks again, and a beat pulls only when no answer comes, at most once in one batch. That pull
heals a lost request.
  Before the first page of an answer came, each beat pulls, and so does each second beat with no page
  between. So on a link that takes longer than a beat (50 ms) for one page, whole answers cross more
  than one time, and a backlog of several small pages drains slower than one page for each request.

## 9. In paros

| What | Where |
|---|---|
| The beat's reconciliation, the pull and its fallback | `paros-consensus/src/node/replication.rs`: `on_heartbeat`, `pull_gap` |
| Serving, learning, the jump | `paros-consensus/src/node/catch_up.rs`: `CATCHUP_BATCH`, `on_catchup_request`, `serve_catchup`, `on_catchup_response`, `on_trimmed_to` |
| The pace of the pages | `paros-consensus/src/replica/catch_up.rs`: `CatchUp::heard_beat`, `CatchUp::asks_more` |
| The fallback bound | `paros-consensus/src/node.rs`: `PULL_FALLBACK_BEATS` |
| The election's broadcast | `paros-consensus/src/node/election.rs`: `start_phase1` |
| A replica of the tier as a server | `paros-consensus/src/replica/catch_up/serve.rs`: `serve` (a `ReplicaNode` answers the request from its learned records), `pages_of_slots` (the pages of one answer) |
| The stall below the acceptor floor | `paros-consensus/src/node/recover.rs`: `tick_recover` |
| The pages of the client table of a trim point | `paros-consensus/src/replica/catch_up/serve.rs`: `pages_of_table` (the server); `paros-consensus/src/replica/catch_up.rs`: `CatchUp::take_page` (the learner) |
| The trim point that a server holds for a learner | `paros-consensus/src/replica/catch_up/held_points.rs`: `HeldPoints` |
| The messages | `Message::CatchUpRequest`, `CatchUpResponse`, `TrimmedTo` |

The rule is stated in the doc comments of `serve_catchup`, `on_trimmed_to` and `pull_gap`,
and in the comments of `on_heartbeat`.

**Core probes:**

- `"catch-up: a follower replays the decided prefix to a leader that advertises a lower commit"`.
- `"catch-up: a stalled pull asks the whole pool"`.
- `"catch-up: a copy of a beat asks for nothing"`: a node reconciles its chosen prefix once with
  each numbered beat, because a leader sends copies of its last beat while it waits for its disk.
- `"catch-up: a replay stops at the server's own faulty chosen record"`.
- `"catch-up: a page asks for the next one before the beat"`.
- `"catch-up: a beat of the batch that asked pulls nothing"`: a learner pulls at most once in one
  batch, because the beats that queued behind a slow disk all reach it in one batch, and each
  pull would bring the same page again. The first beat of the next batch is the retry.
- `"catch-up: one request brings several pages of decided slots"`.
- `"catch-up: a trim-point jump resolves a repair probe's blocked slot"`.
- `"catch-up: a trim point crosses in several pages of the client table"`.
- `"catch-up: a push of taken pages asks for the page after them"`.
- `"catch-up: a learner gives up a trim point that no peer serves"`.

**Judges today:**

- Core probes, all reached by `consensus-sim`'s coverage gate: "catch-up: a stalled pull asks the
  whole pool", "catch-up: a follower replays the decided prefix to a leader that advertises a
  lower commit", "catch-up: a replay stops at the server's own faulty chosen record".
- `LEARNED_CHOSEN` ("a learned value is the chosen value") and the liveness judge
  (`Cluster::converged`: every node that is not retired learned its log once the faults stop).
- The model [`specs/tla/multi-paxos/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/multi-paxos/) (commit and catch-up) and the trim-point jump of
  [`specs/tla/truncation/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/truncation/).

**Divergences from the sources:**

- etcd-raft's leader **probes** each follower and pushes appends ([etcd-raft replication §2]).
  paros's follower **pulls**, because paros tracks slots, not followers.
- [PML §5.5] and [PMMC §4.2] install an application snapshot. paros runs no application, so a
  `TrimmedTo` carries only the floor and the journal state, its client table in pages.
- `TrimmedTo` carries no ballot, so a jump cannot move a promise (#180).

## 10. Pitfalls

- **A missed slot 0 (#56).** "Nothing chosen" and "slot 0 chosen" were one wire value, so a
  follower that missed exactly slot 0 never pulled. `Option<Slot>` fixed it: `None` orders below
  `Some(Slot(0))` (the `on_heartbeat` comment; witness seed 283, commit `3a22400`).
- **A pull to a dead address (#641).** After a machine rename, a lagging initial member's lane to the
  leader dialed a dead address, every pull went there, and the settle-tail prefix check failed.
  The pool fallback fixed it. Red to green: seed 9185416370593795425, red on main `7cc3bbf`.
- **An off-by-one at the floor.** Serving a push from `commit` instead of `commit + 1` wasted an
  entry and, at the floor boundary, turned a one-slot-behind peer into a trim-point jump (the
  `on_heartbeat` comment).
- **A page with a silent gap.** A server that skipped its own faulty record would make the
  requester's walk stall on a range the reply claimed to cover. A page stops at the hole.

## 11. Relatives

- [Multi-Paxos log](multi-paxos-log.md): the chosen prefix that catch-up extends.
- [Pipelining and resend](pipelining-and-resend.md): the repair for open rounds; catch-up is the
  repair for closed ones.
- [Persist before send](persist-before-send.md): why the chosen index can be relaxed.
- [Truncation and the trim-point jump](truncation.md): how a floor moves.

## 12. Sources

- [PML] *Paxos Made Live*: `docs/references/papers/paxos-made-live/transcript.md` §4.2 (the
  catch-up mechanism), §5.5 (catch-up via snapshot).
- [PMMC] *Paxos Made Moderately Complex*:
  `docs/references/papers/paxos-made-moderately-complex/transcript.md` §4.2 (garbage collection;
  a lagging replica fetches a snapshot).
- [etcd-raft replication §2, §4]: `docs/references/etcd-raft/replication.md` §2 (progress
  states), §4 (the snapshot fallback).

[PML §4.2]: ../../references/papers/paxos-made-live/transcript.md
[PML §5.5]: ../../references/papers/paxos-made-live/transcript.md
[PMMC §4.2]: ../../references/papers/paxos-made-moderately-complex/transcript.md
[etcd-raft replication §2]: ../../references/etcd-raft/replication.md
[etcd-raft replication §2, §4]: ../../references/etcd-raft/replication.md

# Batchers and unbatchers

Group: Compartmentalization. Status: written 2026-12-15.

With batching, a leader puts many commands in one slot. But the leader still receives one
message per command, so its cost stays linear in commands. A **batcher** takes the job of
forming batches off the leader: clients send to a batcher, and the batcher sends the leader one
message per batch. An **unbatcher** takes the job of answering each command off the replica
([SRSM §4.1–§4.2]). In paros a slot holds a **batch of requests** (`Command::Batch`), the
replica runs each request alone, and the replica of the slot sends one result batch to an
unbatcher, which answers each client (#145 (batchers), #1789 (C3)).

## 1. Problem

In [SRSM §4.1], "the leader's cost is linear in the number of *commands* (it receives `n`
messages per batch of `n`)", while the acceptors' and proxies' costs are per batch. After
proxy leaders and batching, the leader is the bottleneck again. [SRSM §4.2]: a replica that
executed a batch of `n` sends `n` replies.

## 2. Model

- The Multi-Paxos model. A slot holds a batch: a list of requests, each with its client and its
  request id (`Request`). A request is a write or a control (`Op`).
- The replica judges each request of a slot alone, in batch order
  (`JournalState::apply`), so a batch changes nothing a client can observe beside the order.
  Any request of any journal can be batched, with one writer or many.
- A **client table** at each replica keeps, per client, its last request that ran and its
  outcome (frankenpaxos `Replica`): a copy of the last request gets that outcome again
  (`Outcome::Repeat`), an older request runs nothing (`Outcome::Stale`). So a request runs once,
  however many times a batch that holds it is chosen. A request of no client
  (`ClientId::UNSET`) skips the table.
- A batcher and an unbatcher are stateless. A batcher may crash and lose what it queued; its
  clients see no answer and send again.

## 3. Roles and state

| Role | State | Durable? |
|---|---|---|
| `Batcher` | one lane of requests per journal, the limits, the batches a non-leader refused | no |
| `Unbatcher` | nothing: a pure scatter of a `ResultBatch` | no |
| Leader | unchanged: it sees one proposal per batch | the slot is durable as any other |
| Replica | the client table, in the journal state | with the journal state |

## 4. Normal flow

1. A client sends a request to a batcher.
2. `Batcher::push` queues the request in its journal's lane. A lane never mixes journals.
3. The lane **flushes** when it holds `BatchLimits::flush_requests` requests, when the next
   request would pass the leader's limits, or at the driver's `Batcher::tick` (the core has no
   timer). A batcher of paros-journal calls it once the first request of the lane waited
   `Tunables::batch_delay` (1 ms by default), and at each beat.
4. The batcher sends the lane to the journal's leader as one batch; the leader proposes it in
   one slot (`ColocatedNode::propose`).
5. Each replica applies the slot and runs each request alone. The replica `slot % replicas`
   (`ReplicaId::replier_of`; the leader's own replica when the deployment has no replica tier)
   sends the slot's `ResultBatch` to an unbatcher, round robin over `Config::unbatcher_count`.
   Each other replica of the tier sends a `ResultBatch` too when the slot holds a copy of a
   request that ran before, with the answers of the copies alone.
6. `Unbatcher::scatter` gives each client its `Reply`.

```mermaid
sequenceDiagram
    participant C1 as Client 1
    participant C2 as Client 2
    participant B as Batcher
    participant L as Leader
    participant R as Replica (slot mod n)
    participant U as Unbatcher
    C1->>B: Request(1, w1)
    C2->>B: Request(1, w2)
    Note over B: lane of journal J flushes
    B->>L: Batch[w1, w2]
    Note over L: one slot, Phase 2
    L->>R: Commit (via proxy leaders)
    Note over R: runs w1, then w2
    R->>U: ResultBatch(slot, 2 replies)
    U->>C1: Reply(w1)
    U->>C2: Reply(w2)
```

## 5. Recovery flow

- **A batch too large.** The leader refuses it `TooLarge`. The batcher learns the leader's
  limits (`Batcher::lower_limits`: a limit only goes down) and sends each request of it again
  alone.
- **Not the leader.** A node that does not lead refuses the batch. The batcher holds it
  (`Batcher::not_leader`) and, once it learns a new leader, sends it there
  (`Batcher::leader_changed`), as frankenpaxos's `Batcher` does. The batch can so be chosen in
  two slots: the client table runs each request once.
- **No answer.** The client sends its request again with the same id. The client table answers a
  copy of a request that ran with its first outcome.

## 6. Why it is safe

A batch is one value of one slot, so Paxos chooses it whole or not at all. Each request is
judged alone at apply, exactly as it would be in a slot of its own at that place in the log.
The client table makes a request that is chosen more than once run once. The model
[`specs/tla/batcher/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/batcher/) checks the batcher's lanes, the client table (rule `Table = "client"`;
control `table_none`, a replica without the table runs a write two times) and the scatter.

## 7. Liveness

- Batchers are embarrassingly parallel ([SRSM §4.1]).
- A lane flushes at the latest one `Tunables::batch_delay` after its first request. A batch that
  a node refused goes out again at the next beat.
- A dead batcher loses only its queued and held batches, which its clients send again.
- A batcher or an unbatcher whose machine is gone for good gets a new place on another machine,
  under the same index, and the running clients and replicas change the address in place (D21 of
  [`paper-departures.md`](../../design/paper-departures.md)).

## 8. Costs

- One extra hop: client → batcher → leader, and replica → unbatcher → client.
- The leader receives one message per batch ([SRSM §4.1]).
- A request waits up to one `Tunables::batch_delay` in a lane that does not fill.
- [SRSM §8.4]: batching with 2 batchers and 2 unbatchers took the batched deployment to about
  300,000 commands/s, and larger batches to about 500,000.

## 9. In paros

| What | Where |
|---|---|
| The pure roles | `paros-consensus/src/batcher.rs`: `Batcher` (`push`, `tick`, `lower_limits`, `not_leader`, `leader_changed`), `BatchLimits`, `Batch`, `Unbatcher::scatter` |
| The value of a slot | `paros-consensus/src/journal/command.rs`: `Command`, `Request`, `Op` |
| The client table | `paros-consensus/src/journal/state.rs`: `JournalState::apply` |
| The reply | `paros-consensus/src/contract/reply.rs`: `Reply`, `ResultBatch`; `replica.rs`: `replies_of` |
| The TLA+ models | [`specs/tla/batcher/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/batcher/) (traced by `BatcherTrace.tla`) and [`specs/tla/compartments/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/compartments/) |
| The journal tasks | `paros-journal/src/task/batcher.rs` (`run_batcher`), `task/unbatcher.rs` (`run_unbatcher`); the handle's pseudonyms and re-sends in `handle.rs` |

**Judges today:**

- The Quint model `crates/lib/paros-consensus/models/Batcher.qnt` has the rules of the lanes, of the
  held batches, of a landing through the client table and of the scatter. It follows each step of
  the batcher walk of `consensus-sim`: each step names the writes, the batches and the results that
  the code sent, in order, and the model must allow it. `tests/models/batcher.rs` has the planted bugs that
  turn it red, and a control for each rule of the model. The log of this walk is a party of the test
  with its own client table, so the model does not judge the table of `journal/state.rs`.
- `consensus-sim`'s batcher walk (`src/batcher.rs`): closed-loop clients, two leaders, a
  network that drops and duplicates. Oracles "a batch holds the writes of one journal", "a
  merged batch stays within the limits", "a batch holds each write's own records", "the
  unbatcher answers each write with its own records" and "the records of a write are in its
  journal at most once"; it must reach a merged batch, a scattered result, a write alone, a
  write that landed twice and a held batch that went to a new leader. Its leader lands a batch
  through a model of the client table, so the last oracle judges the batcher: it keeps the
  client and the id of a request across its re-sends.
- The cluster walks: the journal oracle folds each request through its own client table, and
  "a reply gives a request the outcome it got when it ran" and "the replica of a slot answers
  its clients" judge every reply.
- journal-sim draws zero to two batchers and zero to two unbatchers per seed, under every fault
  level. Its judge `once` turns red when two results of one request name two outcomes (the
  request ran two times).
- Core probes "batcher: a write goes alone", "batcher: a held batch goes to a new leader",
  "unbatcher: a result batch answers several clients", "journal: an older request of a client
  is dropped" and "journal: a client's last request is answered from the table".

**Divergences from the sources:**

- [SRSM §4.1] sends to a random batcher. The handle of paros-journal draws one for each copy of a
  request, among the batchers that are not silent: D20 of
  [`paper-departures.md`](../../design/paper-departures.md) (the core leaves the choice to the
  driver). A replica sends its result
  batches to the unbatchers in turn, not at random: D11 of
  [`paper-departures.md`](../../design/paper-departures.md).
- A batcher of paros-journal follows the hint of the node that gave a batch back, and sends a
  copy that a client sent again to every node, where frankenpaxos asks the leaders who leads: D9 of
  [`paper-departures.md`](../../design/paper-departures.md).
- [SRSM §4.2] sends the results of a batch of reads to an unbatcher. In paros the driver of the
  replica answers each read: D18 of [`paper-departures.md`](../../design/paper-departures.md).

## 10. Pitfalls

- **A client with two requests in flight.** The table keeps one request per client: a request
  below the last one that ran is dropped as stale and gets no reply. A client has one request in
  flight, as in the paper. The handle of paros-journal runs many calls at once, so it speaks as
  one pseudonym for each call in flight, like a frankenpaxos client.
- **A refusal that comes many times.** A batcher that sends a refused batch again for each
  refusal it hears doubles the copies at each hop when many nodes refuse one batch: the copies
  fill the inboxes of the nodes, the votes come late, and the leader opens round after round. A
  refusal names its node, and the batcher holds only the requests that it sent to that node and
  still waits for.
- **A shared waiter that breaks replay.** A batcher that parked on the address book's watch
  channel added a second waiter there, and tokio spread the waiters in an order the seed did not
  decide; same-seed replay broke. The batcher reads the cached book instead (commit `544e289`).

## 11. Relatives

- [Proxy leaders](proxy-leaders.md): the other half of the leader's load.
- [Replica tier](replica-tier.md): the replica that answers a slot.
- [Writer fence](writer-fence.md): how the journal judges a write under a leader.

## 12. Sources

- [SRSM] *Scaling Replicated State Machines with Compartmentalization*:
  `docs/references/papers/scaling-rsm-compartmentalization/transcript.md` §4.1 (batchers), §4.2
  (unbatchers), §8.4 (the ablation).
- frankenpaxos: `docs/references/frankenpaxos/04-compartmentalization.md` §2 (`Batcher`).

[SRSM §4.1]: ../../references/papers/scaling-rsm-compartmentalization/transcript.md
[SRSM §4.2]: ../../references/papers/scaling-rsm-compartmentalization/transcript.md
[SRSM §4.1–§4.2]: ../../references/papers/scaling-rsm-compartmentalization/transcript.md
[SRSM §8.4]: ../../references/papers/scaling-rsm-compartmentalization/transcript.md

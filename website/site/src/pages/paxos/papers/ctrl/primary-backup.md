---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: primary-backup
scenes: "primary-backup"
description: Yes. In Kafka the leader has all committed messages, and it can ask the followers which faulty ones are committed.
---

CTRL is for replicated state machines. Two other classes of systems can also lose data, spread
corruption or become unavailable after a storage fault: primary-backup systems and
[Dynamo-style quorums](../dynamo-quorums/) (section 6).

Primary-backup systems do not all start from the same place:

| System | Storage faults today |
|---|---|
| Redis | It relies on the local file system: no checksums, and it does not handle storage errors. Its storage layer needs several changes. |
| Kafka | It uses checksums and handles errors carefully. But it uses no knowledge of the protocol to repair. |

So the paper takes Kafka as its example. Kafka is a distributed persistent message queue. Clients
publish messages to topics and subscribe to them, and the nodes store the messages in a log.

<div data-scene="primary-backup"><p class="aside">The animation needs JavaScript.</p></div>

**Kafka is similar to a replicated state machine: all messages go through a leader that has all
committed data. So nearly the same recovery applies.**

| Replicated state machine | Kafka |
|---|---|
| leader, followers | primary, backups |
| a majority has the entry | `min.insync.replicas` nodes persisted the message |
| leader completeness | only an *in-sync* replica can become the leader (the default, with *dirty election* disabled) |
| ⟨epoch, index⟩ | ⟨`topic_id`, `message_id`⟩ |

## The number of answers

With replication factor N, the paper lets the leader discard a message after N −
`min.insync.replicas` nodes answer that they do not have it.

Our reading: the safe number is one more. If two of three nodes have a committed message, one node can
correctly say that it does not have it. The paper itself has this "+ 1" for Dynamo-style quorums.

<aside class="callout" data-tag="In paros">
<p>paros is Multi-Paxos, not a primary-backup system. Its leader fills a faulty slot with no value only
after a full Phase 1 quorum of answers that qualify (<code>slot_decidable</code> in
<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proposer.rs"><code>proposer.rs</code></a>).</p>
</aside>

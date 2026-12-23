---
layout: ../../../../layouts/Paper.astro
paper: multi-paxos
topic: phase-1-once
scenes: "phase-1-once"
description: A new leader runs Phase 1 one time, with one number, for all the instances that it does not know.
---

A proposer picks a value only in Phase 2: after Phase 1, a report determines the value, or the
proposer is free. So a leader can run Phase 1 before it has a command, for all the instances in
advance.

**A new leader runs Phase 1 one time, with one proposal number, for all the instances that it does
not know.** One short message says "number 2, for instance 2 and later".

The answer is short too. An acceptor reports only the instances in which it accepted a proposal. For
all the others, its one promise means "nothing to report".

<div data-scene="phase-1-once"><p class="aside">The animation needs JavaScript.</p></div>

A new leader starts after the last leader failed. It is a learner in all the instances, so it should
already know most of the chosen commands, and it asks only for the rest. At the first start of the
system, every report is empty.

After Phase 1, the leader does two things:

- In an instance with a report, it proposes the value of the
  [highest-numbered proposal](../../paxos/two-phases/) that was reported.
- In the other instances, it can propose any command that a client sends.

The leader keeps its number until a server takes over with a higher one.

## In paros

- [`Message::Prepare`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/contract/message.rs) has one ballot (the proposal number in
  paros) and `from_slot`: one message for that slot and all later ones.
- [`Message::Promise`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/contract/message.rs) carries the accepted records in pages of limited
  size.
- [`merge_report`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proposer.rs) keeps, for each slot, the report with the highest ballot.

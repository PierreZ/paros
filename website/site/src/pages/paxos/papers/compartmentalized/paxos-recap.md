---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: paxos-recap
scenes: "paxos-recap"
description: "A short recap: Phase 1 reads the old votes, and Phase 2 writes new votes."
---

How does Paxos choose one value, when machines can fail? Consensus means: choose one value from the
values that are proposed. This is a short recap, because the next pages change *who* sends these messages and *who* must answer.

The network is asynchronous: messages can be lost, late or out of order. Machines have any speed,
nobody can assume that their clocks agree, and they can crash. But they do not lie (no Byzantine
failure).

You choose **f**, the number of machines that can fail. To survive `f` failures, Paxos has any
number of clients, at least `f + 1` proposers and `2f + 1` acceptors.

<div data-scene="paxos-recap"><p class="aside">The animation needs JavaScript.</p></div>

**A value is chosen when a majority of the acceptors votes for it.**

- **[Phase 1](../../paxos/two-phases/) reads old votes.** The proposer sends `Phase1a` to at least a majority. Each acceptor
  answers with `Phase1b`, and the proposer learns the values that [may already be chosen](../../paxos/old-value-wins/).
- **Phase 2 writes new votes.** With a majority of `Phase1b` answers, the proposer sends
  `Phase2a⟨x⟩`. Each acceptor ignores the message, or votes for `x` and answers `Phase2b⟨x⟩`.

## In paros

- The messages have other names: `Prepare`, `Promise`, `Accept` and `Accepted` are `Phase1a`,
  `Phase1b`, `Phase2a` and `Phase2b` ([`message.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/contract/message.rs)).
- paros also covers a damaged disk record, which the paper does not: departure
  [D13](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos).

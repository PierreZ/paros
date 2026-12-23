---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: observations
scenes: "observations"
description: CTRL uses three properties that most replicated state machine systems have, a leader, epochs and leader completeness.
---

A correct recovery must know how the system updates its data and how it elects its leader. What does
CTRL suppose about the protocol?

<div data-scene="observations"><p class="aside">The animation needs JavaScript.</p></div>

**CTRL uses three properties that are common to most replicated state machine systems: a leader, epochs
and leader completeness.**

| Property | What section 3 says |
|---|---|
| Leader-based | One node is the leader. All updates of the replicated data go through it. |
| Epochs | Time is cut into *epochs*, with at most one leader in each. An entry has the epoch in which it was appended, and its index. So ⟨epoch, index⟩ names one entry only. |
| Leader completeness | A node does not vote for a candidate if its own data is more up-to-date. Committed data is on a majority, and a candidate needs a majority, so the leader has all committed data. |

Some protocols do not specify leader completeness, but earlier research confirms that most systems have it.

## The limit

CTRL does not apply directly to a few consensus approaches. For example, some implementations of
Paxos let updates go through many leaders at the same time (reference 50, EPaxos). The authors believe
that CTRL can be extended to them, and leave this as future work.

## Two components

- The [local storage layer](../storage-layer/) reliably detects the faulty data of a node.
- The *distributed recovery protocol* gets the data back from the redundant copies, first for
  [the log](../fix-followers/), then for [the snapshots](../snapshots-differ/).

Both use knowledge of the protocol.

<aside class="callout" data-tag="In paros">
<p>Paxos has no leader completeness at the election. An acceptor
(<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/acceptor.rs"><code>Acceptor::prepare</code></a>) compares ballots, and refuses a
candidate that starts below its trimmed log. It never asks who has the newer log, so a leader holds each possibly chosen value only after Phase 1
(<a href="https://github.com/PierreZ/paros/blob/main/docs/analysis/storage/ctrl-multipaxos-restatement.md">the restatement of CTRL</a>, R1).</p>
</aside>

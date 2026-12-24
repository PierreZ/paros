---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: words
scenes: "words"
description: The paper uses the words of Raft and ZAB. Most have one word in Paxos, but two properties are different.
---

The paper speaks of leaders, followers and epochs. Only its footnote 2 names the Paxos words: a follower is an
acceptor, and the leader is a proposer. The paper says that Paxos,
ZAB and Raft all do the same work: they keep a replicated log consistent.

<div data-scene="words"><p class="aside">The animation needs JavaScript.</p></div>

**An entry is committed when a majority of the nodes persisted it. In the words of Paxos: a value is chosen in
its slot.**

A state machine is a data structure in the memory of each node. All nodes apply the same commands in order, so all states are
identical. A lost or overwritten committed command breaks safety (section 2.2).

| Paper | Paxos, in parts 1 to 4 | paros |
|---|---|---|
| node | one machine that is proposer, acceptor and replica | `ColocatedNode` |
| leader | the proposer that finished Phase 1 | `NodeRole::Leader` |
| follower | each other node, as acceptor and replica | `NodeRole::Follower` |
| epoch (Raft: term) | round | `Ballot` |
| log index | slot | `Slot` |
| log entry: a state-machine command and data (footnote 1) | the value of a slot | `Command` |
| persisted by a node | the vote of an acceptor, in Phase 2 | `AcceptorWrite::AppendAccepted` |
| committed | chosen | `HardState::chosen_index`: chosen up to here |
| apply | execute | `Replica` |
| metainfo: epoch, vote for a candidate | the promise of an acceptor | `HardState::max_promised_ballot` |
| snapshot | snapshot of a replica | none: `JournalState` is the nearest |

## Two differences

- **What a new leader knows.** The paper assumes that an elected leader has all committed entries
  (section 3). A Paxos leader knows each possibly chosen value only *after* Phase 1.
- **The order.** The paper commits entries in order (section 3.4.2). Paxos can choose slot 5 before slot 4, so nothing follows for
  slot 5 from an empty slot 4.

<aside class="callout" data-tag="In paros">
<p>Both differences change the recovery. <a href="https://github.com/PierreZ/paros/blob/main/docs/analysis/storage/ctrl-multipaxos-restatement.md">A design note</a> restates
CTRL for Multi-Paxos: the leader decides after Phase 1, and fills one slot with a <code>Noop</code> where CTRL
discards the entry and all later entries.</p>
</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../../multi-paxos/words/">Which word is which?</a>, <a href="../../matchmaker/paxos-recap/">What do we take as known?</a>, <a href="../../matchmaker/log-regions/">What does a new leader know about the log?</a>, <a href="../observations/">Which properties of the protocol does CTRL use?</a></nav>

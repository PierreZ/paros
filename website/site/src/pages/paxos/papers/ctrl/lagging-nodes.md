---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: lagging-nodes
scenes: "lagging-nodes lagging-nodes-2"
description: CTRL recovers in all 5,000 cases where nodes also crash and lag, because it keeps committed entries and discards only entries that are not committed.
---

In the tests before, each entry is committed and is on all nodes. Real logs are not so clean: nodes
crash and lag, and one index can have different epochs on different nodes.

<div data-scene="lagging-nodes"><p class="aside">The animation needs JavaScript.</p></div>

**A leader with a faulty log repairs what is committed, discards a faulty entry that is not committed and
that it cannot recover, and then repairs the followers.** The state of the drawing is `⟨S1:[a¹,_,_], S2:[b²,c³,_], S3:[b²,_,_]⟩`; the superscript
is the epoch (section 5.1.1).

This one state has three cases of [the log recovery protocol](../three-answers/):

| Entry | Faulty on | Committed? | Action of `S2` |
|---|---|---|---|
| `b`, index 1 | `S2` | yes, `S3` has it | fix it from `S3` |
| `c`, index 2 | `S2` | no, and it cannot be recovered | discard it |
| `a`, index 1 | `S1` | no | tell `S1` to discard it, then replicate `b` |

## The test

The framework crashes a random set of nodes at different points while it inserts entries. So nodes
can lag, and entries can be uncommitted. From each state that results, it corrupts different entries:
5,000 test cases.

<div data-scene="lagging-nodes-2"><p class="aside">The animation needs JavaScript.</p></div>

| Table 5 (b) | Cases | Original: unavailable | Original: unsafe | Original: correct | CTRL: unavailable | CTRL: unsafe | CTRL: correct |
|---|---|---|---|---|---|---|---|
| LogCabin | 5,000 | 4,194 | 141 | 665 | 0 | 0 | 5,000 |
| ZooKeeper | 5,000 | 1,306 | 1,806 | 1,888 | 0 | 0 | 5,000 |

<aside class="callout" data-tag="In paros">
<p>A paros leader discards no entry: where a full Phase 1 quorum shows that nothing was chosen, it
proposes a <code>Noop</code> at that one slot
(<a href="https://github.com/PierreZ/paros/blob/main/docs/analysis/storage/ctrl-multipaxos-restatement.md">rule R3</a>).
The simulation makes this meeting of faults on purpose: one follower lags, the other one has a faulty
vote, and the leader stops
(<a href="https://github.com/PierreZ/paros/blob/main/crates/sim/journal-sim/src/under_test/aimed_rot.rs"><code>lagging_vote</code></a>).</p>
</aside>

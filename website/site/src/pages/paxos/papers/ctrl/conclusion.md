---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: conclusion
scenes: "conclusion"
description: CTRL repairs a range of storage faults at a small cost, and other classes of systems are still vulnerable.
---

A copy on another node looks like an easy repair. The paper shows that it is surprisingly hard.

<div data-scene="conclusion"><p class="aside">The animation needs JavaScript.</p></div>

**Protocol-aware recovery uses the knowledge of the protocol to repair storage faults correctly. CTRL
does this for replicated state machines, with little performance overhead.**

The main results of the paper:

| Question | Original systems | CTRL |
|---|---|---|
| [All combinations of corrupted entries](../targeted-corruptions/), 2,401 cases where a recovery is possible (Table 4) | 46 correct | 2,401 correct |
| [Random block corruptions](../random-faults/), 5,000 cases (Table 5(a)) | LogCabin 3,469 correct, ZooKeeper 3,537 | 5,000 correct in each system |
| [Write throughput](../write-cost/), a workload of only writes (section 5.2) | the reference | on a hard disk, 8% to 10% lower with 32 clients, and up to 18% lower with 2 (Figure 7); on an SSD, at most 4% lower |
| [Repair of one entry](../read-cost-and-recovery-time/) of 30,000 in LogCabin (section 5.2) | 1.24 s, 32 MB | 1.2 ms, 7 KB |

## What is left

The authors call this work only a first step (section 8). [Primary-backup systems](../primary-backup/)
and [Dynamo-style quorums](../dynamo-quorums/) are still vulnerable. The authors believe that protocol-aware
recovery applies to them, and hope for more work on it.

<aside class="callout" data-tag="In paros">
<p>paros applies the approach to Multi-Paxos. The rules of CTRL are for Raft and ZAB, and three of them are
wrong for Multi-Paxos as written: the design note
<a href="https://github.com/PierreZ/paros/blob/main/docs/analysis/storage/ctrl-multipaxos-restatement.md"><code>ctrl-multipaxos-restatement.md</code></a>
gives the new form of each one.</p>
</aside>

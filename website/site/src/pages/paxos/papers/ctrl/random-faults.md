---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: random-faults
scenes: "random-faults"
description: With random corrupted blocks the original systems are incorrect in about 30% of the cases, and with block errors in about 50%; CTRL recovers in all.
---

The [targeted test](../targeted-corruptions/) corrupts chosen entries. A real fault hits a block of
the file system, and one block contains several entries. What happens then?

<div data-scene="random-faults"><p class="aside">The animation needs JavaScript.</p></div>

**A corrupted block makes the original systems unsafe or unavailable in about 30% of the cases, and a
block error makes them unavailable in about 50%. CTRL recovers in all cases** (section 5.1.1).

## The test

1. Replicate a few entries to all nodes.
2. Choose a random set of nodes.
3. In each of these nodes, corrupt one random block of the files that contain the log.
4. Do this again for 5,000 test cases.
5. Do the same with block errors, for 5,000 more.

The fault hits a whole block, so several entries and their checksums are faulty together.

Table 5 (a) has all the outcomes:

| System | Fault | Cases | Original: unavailable | Original: unsafe | Original: correct | CTRL: unavailable | CTRL: unsafe | CTRL: correct |
|---|---|---|---|---|---|---|---|---|
| LogCabin | corruptions | 5,000 | 738 | 793 | 3,469 | 0 | 0 | 5,000 |
| LogCabin | errors | 5,000 | 2,497 | 0 | 2,503 | 0 | 0 | 5,000 |
| ZooKeeper | corruptions | 5,000 | 807 | 656 | 3,537 | 0 | 0 | 5,000 |
| ZooKeeper | errors | 5,000 | 2,469 | 0 | 2,531 | 0 | 0 | 5,000 |

## Why an error is never unsafe

On a block error, the original systems simply [crash the node](../crash/). A node that is down gives no
wrong answer, but the system can lose its majority.

<aside class="callout" data-tag="In paros">
<p>The simulation of paros injects more kinds of faults: at its level <code>Rot</code>, a write can rot, go
to a wrong place or never arrive, and a read can fail with <code>EIO</code>
(<a href="https://github.com/PierreZ/paros/blob/main/crates/sim/journal-sim/src/level.rs"><code>level.rs</code></a>).
It damages an entry only where a majority of clean copies of it stays.</p>
</aside>

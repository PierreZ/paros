---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: related-work
scenes: "related-work"
description: The generic approaches count faulty nodes, and CTRL counts faults for each data item.
---

Other approaches also tolerate faults that are not crashes. Why is a special one for storage faults
useful?

<div data-scene="related-work"><p class="aside">The animation needs JavaScript.</p></div>

**CTRL considers faults for each data item. So it is available while a majority is up and one correct copy of
each item exists, even if data on all nodes is corrupted.**

| Generic approach | Limit (section 7) |
|---|---|
| PASC | Two copies of the full state on each node: 2× space. It assumes that not both are faulty, and in most cases it crashes the node on a fault. |
| XFT | At most ⌊(N − 1) / 2⌋ crash and other faults together. |
| UpRight | Also an upper bound on the total of faults. |

CTRL does not tolerate arbitrary faults, for example memory errors. But a system can use both: PASC
against memory faults, and CTRL against storage faults.

## Approaches for one system

Two earlier approaches for replicated state machines make the system unavailable. One of them,
[*MarkNonVoting*](../mark-non-voting/), can also violate safety, because a fault can destroy a promise. CTRL
[stores two copies of the metainfo](../metainfo/).

Other work makes other specific systems more reliable.

## Studies of faults

- Many studies show storage faults in hard disks and in SSDs. Cheap devices are more likely to have them, and many
  deployments use cheap devices.
- An earlier study of the authors found that distributed systems do not use their redundancy
  effectively. It did not find the [safety and availability violations](../taxonomy/) of this paper.
- The reason: it injected one storage fault on one node at a time. This paper adds crashes and network
  failures.

<aside class="callout" data-tag="In paros">
<p>paros also counts a fault for one slot, never for the node: an acceptor with a damaged record still votes in all
other slots (<a href="https://github.com/PierreZ/paros/blob/main/docs/analysis/storage/ctrl-multipaxos-restatement.md"><code>ctrl-multipaxos-restatement.md</code></a>).</p>
</aside>

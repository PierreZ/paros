---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: wait
scenes: "wait wait-2"
description: The leader waits while it has no correct copy and no majority of negative answers.
---

The leader asks for its faulty entry. Two followers do not have it, and two do not answer. Can the
leader discard the entry?

<div data-scene="wait"><p class="aside">The animation needs JavaScript.</p></div>

**No. The leader waits until it gets a correct copy, or until a majority does not have the
entry.**

After the first two answers, the leader sees the same thing in (d)(i) and in (d)(ii). In (d)(i) the
two silent nodes have the entry, so to discard it could violate safety. One more answer is
sufficient in both cases.

<div data-scene="wait-2"><p class="aside">The animation needs JavaScript.</p></div>

A follower with a faulty copy does not help the leader to decide.

| Figure 4 | `S4` answers | The leader |
|---|---|---|
| (d)(i) | the correct entry | repairs its log |
| (d)(ii) | it does not have the entry | has three of five, and discards the entry |
| (d)(iii) | its copy is faulty | waits for `S5` |

If all copies of an entry are faulty, the system remains unavailable. The paper calls this case
unfortunate and unlikely, and it is part of [the guarantee](../guarantees/).

<aside class="callout" data-tag="In paros">
<p>A slot that waits is blocked, and a <code>RepairProbe</code> asks the acceptors that did not answer
again at each tick (<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proposer/probe.rs"><code>proposer/probe.rs</code></a>).
If the probe stays open for <a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node.rs"><code>REPAIR_TIMEOUT_ELECTIONS</code></a> election timeouts, the leader resigns, so that another
node can try.</p>
</aside>

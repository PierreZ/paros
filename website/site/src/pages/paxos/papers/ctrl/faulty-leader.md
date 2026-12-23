---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: faulty-leader
scenes: "faulty-leader faulty-leader-2"
description: A leader with a faulty log first repairs its faulty entries, and only then accepts new commands.
---

CTRL removes the restriction: any node with a more up-to-date log can be the leader, also with
faulty entries. When can this leader accept new commands, and is it safe to elect it?

<div data-scene="faulty-leader"><p class="aside">The animation needs JavaScript.</p></div>

**The leader must repair its faulty entries before it accepts a new command.**

To accept a command, the leader appends it to its log, replicates it and applies it. But all
previous commands must be applied first.

<div data-scene="faulty-leader-2"><p class="aside">The animation needs JavaScript.</p></div>

So the leader repairs its log as early as possible, for better availability. For safety, the crucial
part is to repair this log from the redundant copies on the followers.

## When it cannot repair the entry at once

Cases (b)(i) and (b)(ii) are the simple ones. Section 3.4.1 names two harder situations:

- No follower that the leader can reach knows the entry.
- The entry is faulty on the followers too.

Then the leader must find out if the entry [is committed](../determine-commitment/), and sometimes it
[must wait](../wait/).

<aside class="callout" data-tag="In paros">
<p>paros departs here. A leader with a blocked slot still takes new commands and proposes them in later
slots (<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node.rs"><code>propose</code></a>), because Multi-Paxos
can choose slots out of order. The order of application stays: a replica
applies its slots in order and stops at a hole (<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/replica.rs"><code>replica.rs</code></a>).</p>
</aside>

---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: model-checking
scenes: "model-checking"
description: A Python model explored over 2.5 million log states in which CTRL always recovered, and a small change of a rule gave a safety violation at once.
---

The log recovery has many corner cases. A test tries some of them. A model checker explores the states of
a model of the protocol.

<div data-scene="model-checking"><p class="aside">The animation needs JavaScript.</p></div>

**The number in the rule cannot be smaller: the leader discards a faulty entry only after `⌊N/2⌋ + 1`
`dontHave` responses. With a smaller number, the checker finds a safety violation** (section 5.1.1).

The paper does not print the run that its checker found. The drawing is our example of
[the rule](../determine-commitment/).

## The two checks of the paper

| Check | Result |
|---|---|
| A model in Python, written by the authors | CTRL recovered correctly in all of the more than 2.5 million log states |
| The same model, with key decisions tweaked | the checker finds a violation immediately |
| The TLA+ specification of Raft, with the log recovery of CTRL added | it recovers correctly from corruptions |
| The original TLA+ specification of Raft | it violates safety when entries are corrupted |

The second row is important. Our reading: it shows that the checker can see an error, so the result of the first
row has a meaning.

The last row does not show an error for the faults that Raft expects. The standard assumptions are crashes and
network failures, and [the fault model of CTRL](../fault-model/) adds the faults of the disk.

<aside class="callout" data-tag="In paros">
<p>In paros a slot with a faulty record needs a Phase 1 quorum in <strong>every</strong> earlier
configuration, not one majority. At an old commit, TLA+ models of this rule passed, and their controls
failed, also the one where a faulty record counts as "no vote"
(<a href="https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md">departure D13</a>).
<a href="https://github.com/PierreZ/paros/blob/main/docs/specular.md">Runs of the new tool, Specular,
are postponed</a>.</p>
<p>Today, random walks of the real code with rotted records check that a slot never has two values
(<a href="https://github.com/PierreZ/paros/blob/main/crates/sim/consensus-sim/src/cluster/faults.rs"><code>faults.rs</code></a>).</p>
</aside>

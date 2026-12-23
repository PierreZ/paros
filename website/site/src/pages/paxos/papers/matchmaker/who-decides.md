---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: who-decides
scenes: "who-decides who-decides-2"
description: The protocol makes a change safe. It does not decide when to change, or which machines to use.
---

**No. The protocol says how to change the acceptors safely, and something outside it decides when to
change them and which machines to use.**

The paper calls this choice an orthogonal concern. An administrator can send a configuration to the
leader, or the leader can read it from an external service. The paper has no failure detector and no
rule that starts a change.

<div data-scene="who-decides"><p class="aside">The animation needs JavaScript.</p></div>

A configuration tolerates `f` failures. So with `2f+1` acceptors, one lost acceptor forces nothing.

The paper only says that `f` failures are unlikely as long as failed machines are replaced in a
reasonable time. This is a condition, not a duty.

Its [experiment](../experiment-acceptors/) waits 5 seconds, a delay that the authors call arbitrary.
Until the replacement, the writes continue but are slower: the leader sends each `Phase2A` to a random Phase 2
quorum only (section 7.1).

## Where does f+1 come from?

The paper says that Matchmaker MultiPaxos **can** run with only [`f+1` acceptors](../cheap-paxos/). This is an option:
its experiments use `2f+1`. The paper does not say what a lost acceptor then does, so the next
drawing is our reading.

<div data-scene="who-decides-2"><p class="aside">The animation needs JavaScript.</p></div>

| Acceptors | Phase 2 needs | One lost acceptor, `f = 1` |
|---|---|---|
| `2f+1` | `f+1` | the writes continue (slower in the experiment) |
| `f+1` | all | the writes wait for a reconfiguration |

The `f+1` **answers** of the `2f+1` matchmakers are a different rule: they do not say how
many acceptors there are. The matchmakers store configurations, but they never select one.

<aside class="callout" data-tag="In paros">
<p>The journal controller decides: it can replace a member that stays silent for a set number of
windows (<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-controller/src/rules.rs"><code>silent_windows</code></a>).
With majority quorums, a configuration that names <code>f</code> needs <code>2f+1</code> acceptors; with fewer, paros refuses it
(<code>ShapeError::FailuresNotTolerated</code>).</p>
</aside>

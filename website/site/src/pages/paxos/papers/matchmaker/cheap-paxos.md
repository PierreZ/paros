---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: cheap-paxos
scenes: "cheap-paxos cheap-paxos-2"
description: Cheap Paxos works with f+1 main acceptors and f auxiliary ones. With matchmakers, the paper needs only f+1 acceptors.
---

Each acceptor votes on commands, so fewer acceptors cost less. How few are sufficient?

<div data-scene="cheap-paxos"><p class="aside">The animation needs JavaScript.</p></div>

Cheap Paxos is a Multi-Paxos variant with a fixed set of `f+1` main and `f` auxiliary acceptors.
The auxiliary ones work only to replace a failed main one.

**The paper says that Matchmaker MultiPaxos can run with only `f+1` acceptors, `f` fewer than
Cheap Paxos.** It needs `2f+1` matchmakers in addition. But a matchmaker is not an acceptor, and
it processes one message, a `MatchA`, for each reconfiguration.

<div data-scene="cheap-paxos-2"><p class="aside">The animation needs JavaScript.</p></div>

## Is a lost acceptor always replaced?

The paper does **not** say this.

What it says about `f+1` acceptors:

- The deployment is possible, "as with [Fast Paxos](../fast-paxos/)". There, all `f+1` acceptors are the only
  Phase 2 quorum, and each single acceptor is a Phase 1 quorum.
- For Fast Paxos, it names a cost: worse tail latency and fault tolerance.

What it does not say:

- What occurs after a failure. Our reading: the writes wait until a reconfiguration, because
  Phase 2 needs every acceptor.
- That the protocol starts this reconfiguration. The choice of a configuration [comes from
  outside](../who-decides/), for example from an administrator.
- That it recommends or tested this deployment. All its experiments have `2f+1` acceptors.

With `2f+1` acceptors, a quorum survives `f` failures, so a replacement can wait. The paper asks
only that failed machines are replaced in a reasonable time.

<aside class="callout" data-tag="In paros">

A majority configuration that declares `f` needs `2f+1` acceptors
([`try_with_failures`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/acceptor_config.rs)). The core never replaces an acceptor
alone: the [journal controller](https://github.com/PierreZ/paros/blob/main/docs/design/journal-controller.md) orders it.

</aside>

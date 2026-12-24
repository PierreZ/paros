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
Cheap Paxos.** It needs `2f+1` matchmakers in addition.

But a matchmaker is not an acceptor, and the paper counts one message for each reconfiguration, a `MatchA`. Garbage collection adds a
`GarbageA`.

<div data-scene="cheap-paxos-2"><p class="aside">The animation needs JavaScript.</p></div>

## Is a lost acceptor always replaced?

Not because of `f+1`: the paper never says that. Its introduction says that these protocols "have to
replace failed machines with new machines as the protocol runs", because too many failures stop
them. This is for each deployment, and it gives no time limit.

| On `f+1` acceptors | The paper |
|---|---|
| Is it possible? | Yes, "as with [Fast Paxos](../fast-paxos/)": all of them are the only Phase 2 quorum, and each one is a Phase 1 quorum. |
| What does it cost? | Named for Fast Paxos only: worse tail latency and fault tolerance. |
| What occurs after a failure? | Not said. Our reading: Phase 2 needs every acceptor, so the writes wait for a reconfiguration. |
| What starts the reconfiguration? | Not said. The configuration [comes from outside](../who-decides/), for example from an administrator. |
| Is it tested? | No. The experiments have `2f+1` acceptors. |

With `2f+1` acceptors, a quorum survives `f` failures, so a replacement can wait (our reading). If
it comes in a reasonable time, the paper says, `f` or more failures are unlikely.

<aside class="callout" data-tag="In paros">

A majority configuration that declares `f` needs `2f+1` acceptors
([`try_with_failures`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/acceptor_config.rs)). The core does not replace a
silent acceptor by itself: the [journal controller](https://github.com/PierreZ/paros/blob/main/docs/design/journal-controller.md) or an operator orders it.

A node whose configuration names a retired node, so that no matchmaker quorum can take it, does not
pick another one by itself: the journal controller can give it a configuration that the matchmakers keep
([departure M1](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos)).

</aside>

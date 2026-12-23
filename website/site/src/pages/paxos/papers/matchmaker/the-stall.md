---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: the-stall
scenes: "the-stall"
description: Only Phase 1 makes a write wait. The old acceptors refuse the old round before the new round is open.
---

Clients write while the leader changes its acceptors. Without Phase 1 bypassing, which writes must
wait?

<div data-scene="the-stall"><p class="aside">The animation needs JavaScript.</p></div>

**Only a write that arrives during Phase 1 waits: `Cold` already refuses round `i`, and the leader may
not use round `i+1` before Phase 1 is complete.**

- **During the matchmaking** no write waits. The leader talks to the matchmakers, and `Cold` still
  votes in round `i`.
- **During Phase 1** each write waits. The leader itself told `Cold` to refuse round `i`.
- **During Phase 2** no write waits. The leader sends each write to `Cnew`.

## Must the leader rebuild all accepted slots?

No. Three things keep the pause short:

- Nobody copies the log to `Cnew`.
- [Phase 1 reads votes](../what-phase-1-reads/) only for the slots after the commit index `kc`
  ([the three regions](../log-regions/)).
- The wait is for the **answer** of a quorum, normally one round trip (our reading).

But the paper wants no pause at all, and the leader does not need this answer for new slots. It knows that the slots after its last command
are empty: its own Phase 1 of round `i` found nothing there, and only it proposes in round `i`.
So it can [skip Phase 1](../phase-1-bypass/) for them, and then [no write waits](../no-stall/).

<aside class="callout" data-tag="In paros">
<p>A leader of paros that may not skip Phase 1 has a longer pause. It campaigns at a new ballot,
and it takes no proposal during the matchmaking and Phase 1
(<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/reconfigure.rs"><code>node/reconfigure.rs</code></a>).</p>
</aside>

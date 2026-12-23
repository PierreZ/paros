---
layout: ../../../../layouts/Paper.astro
paper: multi-paxos
topic: gaps-and-noops
scenes: "gaps-and-noops"
description: A new leader proposes the reported values again and fills the rest of the gap with no-ops.
---

A new leader is a learner, so it should know most of the chosen commands. But its log can have a gap
([the next page](../ahead-of-the-log/) shows how). In the paper's example, it knows commands 1 to
134, 138 and 139.

It runs Phase 1 for the instances that it does not know: 135 to 137, and all after 139. The reports
give two cases:

- Instances 135 and 140 have a report. Phase 2 uses the reported values.
- Instances 136, 137, and all after 140 have no report. The leader is free.

An acceptor shows only the instances of the current step.

<div data-scene="gaps-and-noops"><p class="aside">The animation needs JavaScript.</p></div>

Now the leader executes command 135, but not 138 to 140: 136 and 137 are not chosen yet. The leader
could give these places to the next two commands of clients, but this can take a long time.

**The leader immediately fills each free place in the gap with a *no-op*, a command that changes
nothing in the state.** Each no-op needs Phase 2.

Then each server that learns these commands executes 136 to 140. The next commands of clients get
141 and 142, with Phase 2 only.

## In paros

- The no-op is [`Command::Noop`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/journal/command.rs).
- After Phase 1, a reported slot gets its value again (`Recovered`), and an unreported slot below
  the end of the recovery gets a `Noop` (`Fill`): [`RecoveryStep`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proposer/recovery.rs).
- [`Prepare`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/contract/message.rs) has one `from_slot`: the first slot that
  the acceptor of the new leader keeps. So it also asks for slots that it knows.

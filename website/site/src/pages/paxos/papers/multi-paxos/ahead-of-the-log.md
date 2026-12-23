---
layout: ../../../../layouts/Paper.astro
paper: multi-paxos
topic: ahead-of-the-log
scenes: "ahead-of-the-log"
description: The leader can propose alpha commands ahead, and the price is a gap of alpha minus 1 commands or less.
---

Each instance is separate. So the leader can propose command 142 before it knows that command 141
is chosen, and many commands are on the way at the same time.

This makes gaps possible. All the messages for 141 can be lost, and 142 can be chosen. Then no
other server knows what the leader proposed as command 141.

When no answer comes for instance 141, the leader sends the same accept requests again. If the
leader fails first, the gap stays, and [the next leader closes it](../gaps-and-noops/).

In the drawing, an acceptor shows only instance 141 and later.

<div data-scene="ahead-of-the-log"><p class="aside">The animation needs JavaScript.</p></div>

A system can set a limit, *alpha*, on how far the leader goes ahead. **When commands 1 to *i* are
chosen, the leader can propose commands *i* + 1 to *i* + alpha.** So a gap has alpha - 1 commands
or less, because a gap ends at a chosen command.

| alpha | Commands on the way | Largest gap |
|---|---|---|
| 1 | 1 | 0 |
| 3 | 3 | 2 |

A large alpha lets the leader do more at the same time. It also permits a larger gap, and more
work for a new leader.

Execution never goes ahead. A server that knows command 143 keeps it, and waits for 141 and 142.

## In paros

- paros has no alpha: the core puts
  [no limit on the open rounds](https://github.com/PierreZ/paros/blob/main/docs/knowledge/concepts/pipelining-and-resend.md).
- The leader never sends an `Accept` again. After one election timeout at the same slot, it opens
  a new round with a new Phase 1: [`recover_by_new_round`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/recover.rs).
- A replica applies only the prefix of the log with no gap: [`Replica::advance`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/replica.rs).

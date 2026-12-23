---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: mencius-log
scenes: "mencius-log"
description: The leaders of Mencius own the log entries in turn, and a slow leader fills its entries with noops.
---

How can several leaders share one log? All commands of MultiPaxos go through one leader, which does
much more work for each command than an acceptor or a replica. Mencius is a variant of MultiPaxos
that uses more than one leader.

<div data-scene="mencius-log"><p class="aside">The animation needs JavaScript.</p></div>

**Mencius shares the log entries between the leaders in turn, and a slow leader fills its empty
entries with noops.** Each leader gets commands chosen only in its own entries.

With three leaders (`l1` to `l3` in the paper), the log entries (the paper says "slots" here) are:

| Leader | Its log entries |
|---|---|
| `p1` | 0, 3, 6, … |
| `p2` | 1, 4, 7, … |
| `p3` | 2, 5, 8, … |

This works well when all the leaders go at the same speed. When one leader is slower, its entries
stay empty, and the log has holes.

A replica executes commands in log order, so it stops at the first hole. The commands after the
hole are chosen, but they wait.

A leader that sees that it is behind fills its empty entries with a sequence of noops. A **noop**
is a special command that does not change the state machine. Then the replicas can execute all the
chosen commands.

## In paros

- In paros one leader gives out all the log entries. paros does not build Mencius.

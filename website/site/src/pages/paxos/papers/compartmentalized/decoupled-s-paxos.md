---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: decoupled-s-paxos
scenes: "decoupled-s-paxos"
description: S-Paxos gets a set of machines for each of its five roles, and the leader sees only ids.
---

How do you split [S-Paxos](../s-paxos/) into roles? One server has five of them, so you cannot scale
one role alone.

<div data-scene="decoupled-s-paxos"><p class="aside">The animation needs JavaScript.</p></div>

**Give each of the five roles its own machines: then no message with a command goes through the
leader, which sees only ids.** The paper does the same first step for MultiPaxos and Mencius.

The decoupled deployment has these sets, for `f` faults:

| Role | In the drawing | How many |
|---|---|---|
| disseminators | `ds1`, `ds2` | at least `f + 1` |
| stabilizers | `st1` to `st3` | `2f + 1` |
| proposers | `p1`, `p2` | at least `f + 1` |
| acceptors | `a1` to `a3` | `2f + 1` |
| replicas | `r1`, `r2` | `f + 1` |

A client sends a command to any disseminator. The disseminator puts the command and its id on at
least a majority of the stabilizers, and typically on all of them. Then it sends the id to the
leader.

The leader gets the id chosen in a log entry, and tells one stabilizer. If this stabilizer does not
have the command, it gets it from the other stabilizers. Then it tells the replicas that the
command is chosen.

The replicas execute commands in log order and answer clients as usual.

## In paros

- paros does not build S-Paxos. In paros the leader and the
  [proxy leaders](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proxy_leader.rs) carry the full command.

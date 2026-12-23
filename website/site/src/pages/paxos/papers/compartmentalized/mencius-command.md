---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: mencius-command
scenes: "mencius-command"
description: A command of Mencius carries its log entry, so it shows a slow server that it is behind.
---

How does a slow Mencius server catch up? Each server leads [its own log entries](../mencius-log/), and
the empty entries of a slow one stop the replicas. So this server must first learn that it is behind.

<div data-scene="mencius-command"><p class="aside">The animation needs JavaScript.</p></div>

**A `Phase2a` carries its log entry, so a slow server sees how far behind it is, and skips its empty
entries with noops.**

A Mencius deployment that tolerates `f` faults has `2f + 1` servers. Roughly, each server is a
MultiPaxos leader, an acceptor and a replica.

1. The client sends the command `x` to any server. This server leads `x` and gives it one of its
   log entries, `i`.
2. The leading server sends a `Phase2a` message with `x` and `i` to the other servers.
3. Each server answers with a `Phase2b` message.
4. After `Phase2b` messages from a majority, `x` is chosen. The leading server tells the other
   servers, and it sends the result of `x` to the client.

In step 3, a server also compares `i` with its own entries. If it is behind, it sends a **skip**
message with its `Phase2b` message. It tells the other servers to choose a noop in each
entry that it owns, up to entry `i`.

Example: the next free entry of a server is entry 10, and it receives a `Phase2a` message for
entry 100. It broadcasts a skip message. The other servers put noops in all the entries that this
server owns between 10 and 100.

Coordinated Paxos makes sure that noops are chosen correctly. For the details, the paper refers to
the Mencius paper.

## In paros

- paros does not build Mencius.

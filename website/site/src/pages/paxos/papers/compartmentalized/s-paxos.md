---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: s-paxos
scenes: "s-paxos"
description: S-Paxos chooses the order of command ids, and all servers share the work to copy the commands.
---

How can the leader order large commands without sending them? S-Paxos is a variant of MultiPaxos
that, like Mencius, wants to avoid the bottleneck of one leader.

The leader of MultiPaxos puts the full command in each `Phase2a`, and it alone sends these
messages. When a command has many bytes, or when a batch is large, this copy work is most of the
cost.

<div data-scene="s-paxos"><p class="aside">The animation needs JavaScript.</p></div>

**S-Paxos chooses the order of command ids, not of commands.** All servers copy the commands.
So the commands (data) and their order (control) take separate paths.

An S-Paxos deployment that tolerates `f` faults has `2f + 1` servers. Each server is a MultiPaxos
proposer, acceptor and replica, and has two more roles:

- A **disseminator** takes a command from a client and gives it a unique id. It broadcasts the
  command and the id to the other servers.
- A **stabilizer** keeps this pair in memory. Then it broadcasts an acknowledgement that has the
  id, but not the command.

The dissemination phase puts the command and its id on at least a majority of the servers. When the
leader has acknowledgements from a majority, it knows that the command is **stable**.

Then the leader runs MultiPaxos as usual, with the id in place of the command. It broadcasts
`Phase2a`, receives `Phase2b`, and tells the other servers which id is chosen.

So the log of MultiPaxos holds commands, and the log of S-Paxos holds ids. The leader still orders
the ids and gets them chosen.

## In paros

- paros does not build S-Paxos.

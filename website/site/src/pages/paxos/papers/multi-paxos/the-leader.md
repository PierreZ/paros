---
layout: ../../../../layouts/Paper.astro
paper: multi-paxos
topic: the-leader
scenes: "the-leader"
description: One elected server, the leader, gives each command its place in the log.
---

If each server proposes commands, two servers can propose in the same instance. Then [they can block
each other](../../paxos/progress/) with no end.

So the servers elect one server, the *leader*. It is the *distinguished proposer* in all the
instances: the only server that tries to issue proposals. It is also the *distinguished learner*:
the acceptors answer to it, and it tells the other servers which commands are chosen.

**Clients send their commands to the leader, and the leader decides the place of each command.** If
the leader wants a command as command 135, it proposes that command in instance 135.

The leader is still an acceptor and a learner. The drawing shows it apart from the acceptors.

<div data-scene="the-leader"><p class="aside">The animation needs JavaScript.</p></div>

In most cases this succeeds. It can fail for two reasons:

- A server or a message fails.
- Another server also thinks that it is the leader, and it proposes a different command in
  instance 135.

In both cases the log stays correct, because an instance chooses at most one command. The election
of one leader is only for progress, never for safety.

If a command lost its place, the leader can propose it again in a later instance.

## In paros

- A node that is not the leader does not forward a command. It answers
  [`ProposeResult::NotLeader`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node.rs), with the next leader if it knows one.
- The leader takes the next free slot and opens a Phase 2 round for it:
  [`start_accept_round`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/phase2.rs).
- When a quorum accepted, the leader (or its proxy leader) sends [`Message::Commit`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/contract/message.rs) with the slot
  and the command.

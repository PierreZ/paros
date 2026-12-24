---
layout: ../../../../layouts/Paper.astro
paper: multi-paxos
topic: roles-in-practice
scenes: "roles-in-practice"
description: Replicas, leaders and acceptors are separate processes, and each ballot belongs to exactly one leader.
---

Lamport gives all the roles to each server. The paper ["Paxos Made Moderately Complex"](https://www.cs.cornell.edu/courses/cs7412/2011sp/paxos.pdf) (PMMC) gives each role its own
process. To stay alive with `f` failures, it needs these numbers:

| Process | Job | Number |
|---|---|---|
| Replica | holds the state, executes commands, answers clients | f + 1 |
| Leader | runs Phase 1 and Phase 2 | f + 1 |
| Acceptor | remembers promises and accepted commands | 2f + 1 |

A *slot* is a place in the log: the *instance* of the pages before.

A *ballot* is a proposal number: a pair of a round and the name of a leader. **Ballots compare by
round first, then by leader name, so each ballot belongs to exactly one leader.** With this rule,
`(0,A)` < `(0,B)` < `(1,A)`.

The four messages have short names. `p1a` and `p1b` are the request and the answer of Phase 1,
and `p2a` and `p2b` are those of Phase 2.

<div data-scene="roles-in-practice"><p class="aside">The animation needs JavaScript.</p></div>

A leader runs Phase 1 in a small process, a *scout*, and Phase 2 of each slot in another one, a
*commander*.

One thing is different from Lamport. A PMMC client sends its command to all the replicas, and each
replica proposes a slot for it. The leader keeps the first command that it gets for a slot.

In practice, PMMC says, one machine often runs more than one role.

## In paros

- [`Ballot`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/types.rs) is a round, a node and a step. The step is for Matchmaker Paxos: each
  Phase 1 starts with step 0.
- The names of the messages come from Lamport's words: [`Prepare`, `Promise`, `Accept`, `Accepted`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/contract/message.rs).
- Only the leader gives slots, and a replica does not:
  [the card of the log](https://github.com/PierreZ/paros/blob/main/docs/knowledge/concepts/multi-paxos-log.md).

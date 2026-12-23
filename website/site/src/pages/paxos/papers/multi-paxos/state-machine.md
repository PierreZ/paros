---
layout: ../../../../layouts/Paper.astro
paper: multi-paxos
topic: state-machine
scenes: "state-machine-before state-machine-after"
description: Many servers act as one when they start in one state and execute the same commands in the same order.
---

A service can be one server that executes the commands of its clients in some sequence. The
server is a *state machine*. In each step it takes one command, gives an output and goes to a new
state.

A bank is an example. The clients are the tellers, and the state is the balance of each account.
A withdrawal decreases a balance only if the balance is more than the amount, and its output is
the old and the new balance.

When the one server fails, the service fails. So we use many servers, and each one runs its own
copy of the state machine.

The state machine must be *deterministic*: the same state and the same command always give the
same output and the same new state. Then the copies agree if one condition holds. **All the
servers start in one state and execute the same commands in the same order.**

<div data-scene="state-machine-before"><p class="aside">The animation needs JavaScript.</p></div>

With one order, a client can use the output of any server, and one server can stop with no harm.

<div data-scene="state-machine-after"><p class="aside">The animation needs JavaScript.</p></div>

The hard part is the order, because messages from many clients arrive in different orders. The
[next page](../one-instance-per-slot/) uses Paxos to give all the servers one sequence.

## In paros

- The core runs no user application. Its state machine is the journal:
  [`JournalState`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/journal/state.rs), which each [`Replica`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/replica.rs) computes one command after the other.
- A program with its own state implements the trait
  [`StateMachine`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-replicated-state-machine/src/machine.rs). Its `apply` reads
  no clock and draws no random value.

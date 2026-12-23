---
layout: ../../../../layouts/Paper.astro
paper: multi-paxos
topic: two-leaders
scenes: "two-leaders"
description: With no leader or two leaders the service can stop, but two servers never disagree on a chosen command.
---

The normal case has exactly one leader. Only a short time between a failure and the next election
has none. But an election can go wrong, and then there are two bad cases:

- *No leader.* No server proposes new commands. The service waits, and the log stays as it is.
- *Two leaders or more.* Each one proposes commands in the same instances. Each new prepare
  request stops the accept requests of the other leader, so it is possible that no value is chosen.

In both cases the service can stop. In no case is the log wrong. **Two servers never disagree on
the command that an instance chose, for any number of leaders.**

<div data-scene="two-leaders"><p class="aside">The animation needs JavaScript.</p></div>

Leader `B` wants command `y` in instance 7. It loses the race and does not know it, but Phase 1
tells it: the report with the highest number has command `x`.

The election is not part of the safety rule. An acceptor never asks who the leader is. It compares
proposal numbers, and [this is enough for one instance](../../paxos/old-value-wins/).

So the election is necessary only for progress. It can use a timeout and it can be wrong at times.
The cost of an error is lost time.

## In paros

- An acceptor compares only ballots: `prepare` and `admit` of [`Acceptor`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/acceptor.rs). A refusal
  is [`Message::Nack`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/contract/message.rs).
- A new campaign opens above every round that the node promised or led:
  [`next_campaign_round`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/election.rs).
- The driver draws the election timeout at random
  ([`set_election_timeout`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/policy.rs)), so two nodes rarely start together.

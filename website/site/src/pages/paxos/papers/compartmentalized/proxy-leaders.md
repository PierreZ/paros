---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: proxy-leaders
scenes: "proxy-leaders"
description: The leader gives each command its log entry, and a proxy leader does all the rest of Phase 2.
---

The leader has two jobs. Which one can another machine do?

It handles [3f + 4 messages](../leader-bottleneck/) for each command:

- **Sequencing:** it gives each command a log entry, 0, then 1, then 2.
- **Broadcasting:** it sends `Phase2a`, collects `Phase2b`, and sends the chosen command to the
  replicas.

In the past, the leader did both jobs, but this is not necessary. So the paper adds at least
`f + 1` **proxy leaders**.

<div data-scene="proxy-leaders"><p class="aside">The animation needs JavaScript.</p></div>

**The leader gives the log entry, and a proxy leader does all the rest of Phase 2.**

1. The leader gets `x`, gives it entry `i` and makes one `Phase2a⟨i, x⟩`. It does **not** send it
   to the acceptors.
2. It sends this `Phase2a` to one proxy leader, selected at random. So all the proxy leaders get the
   same load.
3. The proxy leader sends the `Phase2a` to the acceptors and waits for `f + 1` `Phase2b` answers
   (a majority; the [grid](../acceptor-grid/) changes this later).
4. Then it tells the replicas.

Nothing else in the protocol changes. A proxy leader does not vote and does not give log entries.

The leader now handles **2** messages for each command: one in, one out. It is much less of a
bottleneck, and maybe not a bottleneck at all. A proxy leader now has the `3f + 4` messages, but you
can [add proxy leaders](../scale-proxy-leaders/).

This is compartmentalization 1:

| Bottleneck | Decouple | Scale |
|---|---|---|
| the leader | command sequencing and broadcasting | the number of command broadcasters |

## In paros

- Departure [D1](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos): paros does not select at random. The log entry and the round give the proxy leader (`proxy_of`
  in [`acceptor_config.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/acceptor_config.rs)).
- Departure [D10](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos): some rounds run on the leader.
- The leader also learns each decision from the proxy leader, one message more than in the paper
  ([`phase2.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/phase2.rs)).

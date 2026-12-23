---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: read-law
scenes: "read-law read-law-curves"
description: Every replica executes a write and one replica executes a read, so a few writes lower the throughput a lot.
---

The results of [the page before](../read-scalability/) show two strange things (section 8.5). Why do a few writes
cost so much?

- A few more writes lower the throughput a lot. With 90% reads, it is far below 90% of the read-only
  value.
- Only the read-only load grows linearly with the replicas.

<div data-scene="read-law"><p class="aside">The animation needs JavaScript.</p></div>

**A write is work for every replica and a read is work for one, so the peak is
T = n·α / (n·f_w + f_r).**

There are `n` replicas, and each one executes at most `α` commands per second. A part `f_w` of the
load is writes, and `f_r = 1 − f_w` is reads.

At the peak `T`, the writes cost `n·f_w·T`. The reads cost `f_r·T`. All the replicas together can do
`n·α`.

<div data-scene="read-law-curves"><p class="aside">The animation needs JavaScript.</p></div>

With an infinite number of replicas, `T` goes to `α / f_w`. This explains both results:

- **A small change of the writes has a large effect.** The paper says that from 1% to 2% writes, the
  throughput is halved. By the formula, this is exact only at the limit.
- **More replicas have a limit.** With 50% writes, `T` is never more than twice the write-only value.

The formula with `α = 100,000`, in thousand commands per second (our arithmetic):

| Writes | n = 6 | n = 30 | Limit |
|---|---|---|---|
| 0% | 600 | 3,000 | none |
| 1% | 571 | 2,326 | 10,000 |
| 2% | 545 | 1,899 | 5,000 |
| 5% | 480 | 1,224 | 2,000 |
| 10% | 400 | 769 | 1,000 |
| 25% | 267 | 364 | 400 |
| 50% | 171 | 194 | 200 |
| 100% | 100 | 100 | 100 |

This is no defect of the protocol: the paper says that every state machine replication protocol
has it if each replica executes the writes and one executes a read.

## In paros

- Each [replica](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/replica.rs) of
  paros applies every write (a late one can take the state of a peer in place of old entries). Our
  reading: the law applies to paros too.

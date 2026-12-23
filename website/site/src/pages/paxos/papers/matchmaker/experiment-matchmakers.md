---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: experiment-matchmakers
scenes: "experiment-matchmakers experiment-matchmakers-2"
description: The paper replaces the matchmakers ten times, lets one fail, replaces it, and sees no effect on the writes.
---

The third experiment does to the matchmakers what the first one did to the acceptors. Do the
writes notice it? Each run is 40 seconds, with 1, 4 or 8 clients.

<div data-scene="experiment-matchmakers"><p class="aside">The animation needs JavaScript.</p></div>

**A stable leader does not use the matchmakers, so the writes notice neither their replacement
nor their failure.** Table 2 compares seconds 0-10 with seconds 10-20:

| Table 2 | 1 client | 4 clients | 8 clients |
|---|---|---|---|
| Latency, median (ms) | 0.297 → 0.292 | 0.314 → 0.313 | 0.404 → 0.398 |
| Latency, IQR | 0.032 → 0.024 | 0.031 → 0.030 | 0.035 → 0.028 |
| Latency, stdev | 0.077 → 0.061 | 0.093 → 0.098 | 0.383 → 0.067 |
| Commands/s, median | 3,019 → 3,147 | 11,631 → 11,726 | 18,569 → 19,248 |
| Commands/s, IQR | 41 → 51 | 140 → 145 | 391 → 71 |
| Commands/s, stdev | 66 → 72 | 250 → 231 | 478 → 159 |

<div data-scene="experiment-matchmakers-2"><p class="aside">The animation needs JavaScript.</p></div>

The times of the first drawing are those of the text. Figure 15 shows each event about 5 seconds
earlier, and its axis ends at 35 seconds. Our reading: if the figure is correct, seconds 0-10 of
Table 2 already contain some changes.

## Compare the two failures

A failed acceptor made the writes slow, because an acceptor votes on commands. A failed
matchmaker changes nothing, because it is off the critical path.

The matchmakers change in a simple way: [the old set stops](../stop-matchmakers/), then [the new set starts](../choose-matchmakers/). For a
short time, no set answers. This is acceptable only because no write needs an answer.

The last event is a check: an acceptor change after eleven matchmaker changes, ten in the stress
test and one after the failure. The paper concludes
that changes of the matchmakers do not slow a later change of the acceptors.

A failed matchmaker is not harmless for ever. With `f = 1`, a second failure leaves no `f+1`
answers, so no new round can start. This consequence is our reading; the paper does not test it.

<aside class="callout" data-tag="In paros">

In paros, the journal controller owns the handover of the matchmakers, not the leader
([departure M7](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos)). This repository has no such measurement.

</aside>

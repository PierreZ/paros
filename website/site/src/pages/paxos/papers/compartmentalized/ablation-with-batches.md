---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: ablation-with-batches
scenes: "ablation-with-batches"
description: With batches, one more unbatcher gives the largest jump. Nobody knows the best counts before a test.
---

With batches, the leader orders a batch and not a command. The paper does its study again, with
[batchers](../batchers/) and [unbatchers](../unbatchers/). Which steps help now?

<div data-scene="ablation-with-batches"><p class="aside">The animation needs JavaScript.</p></div>

**With one more unbatcher, the paper measures a jump from 500,000 to about 800,000 commands per
second (section 8.4).**

The values of the text of section 8.4, in commands per second (`f = 1`, writes only):

| Deployment | Peak |
|---|---|
| MultiPaxos | 200,000 |
| split, 2 batchers, 2 unbatchers, batches of 10 | 300,000 |
| batches of 50, then of 100 | 500,000 |
| 3 unbatchers | about 800,000 |

The text and the plot differ here. Figure 31b shows about 445,000 for batches of 100, and about
705,000 for 3 unbatchers.

The paper names no bottleneck in this study. Our reading: before the last step it is the unbatchers,
because an unbatcher sends one result for each command.

Two batchers and three unbatchers are sufficient for the clients of this test. With more clients and
a larger load, you need more batchers.

**An open problem.** The method lets you split and scale the components, but it does not tell you how
far to go.

Today a person must find this by hand, with a study such as this one. The authors work on a way to
find the best counts automatically.

## In paros

- paros publishes no measurement of its own.
- In paros, the counts of the roles are part of the configuration. Nothing adds a role by itself:
  [the journal controller](https://github.com/PierreZ/paros/blob/main/docs/design/journal-controller.md)
  "only keeps the shape", with the counts.

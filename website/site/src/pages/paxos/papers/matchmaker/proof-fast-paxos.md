---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: proof-fast-paxos
scenes: "proof-fast-paxos"
description: The safety proof of Fast Paxos with f+1 acceptors and matchmakers.
---

In [Fast Paxos](../fast-paxos/), one round can have votes for different values. The deployment has `f+1` acceptors:
Phase 2 needs all of them, and Phase 1 needs one of each old configuration. Why is it safe?

## The claim is about votes

`P(i)`: if an **acceptor votes** for `v` in round `i`, no other value has been or will be chosen
below `i`. This is sufficient. If `x` is chosen in round `i` and `y` in a later round `j`, an
acceptor voted for `y` in `j`, and `P(j)` excludes `x`.

One round cannot choose two values, because each needs all the votes (our reading: the paper skips
this).

The proof is by strong induction. The proposer finds `k`, the largest round with a vote, and `V`,
the values with a vote in round `k`.

<div data-scene="proof-fast-paxos"><p class="aside">The animation needs JavaScript.</p></div>

**When a value needs every vote of a round, one vote excludes each other value, and two different
votes exclude all values.**

The proposer sends `v` when `V = {v}`, and `any` when `V` has more values. For a round `j < i`:

| Case | `V = {v}` | More values |
|---|---|---|
| 1. `j > k` | nothing is chosen in `j` | nothing is chosen in `j` |
| 2. `j = k` | one acceptor voted `v`, so only `v` can get all votes | no value can get all |
| 3. `j < k` | `P(k)` permits only `v` | `P(k)` permits only `v1`, and only `v2`: so nothing |

Case 1 is that of Matchmaker Paxos. If `Hi` contains `Cj`, a Phase 1 quorum of `Cj` never votes in
`j`. If it does not, `f+1` matchmakers never accept round `j`.

If `k = -1`, Case 1 covers each lower round, and `any` is safe.

## What the proof leaves out

Garbage collection and the change of the matchmakers: the paper calls them almost the same as for
Matchmaker Paxos. Other configurations are a direct extension, if they have the quorum intersections
of Fast Paxos.

<aside class="callout" data-tag="In paros">

paros does not build Fast Paxos. Its quorum systems are a majority and a grid
([`quorum_system.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/quorum_system.rs)).

</aside>

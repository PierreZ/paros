---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: matchmaker-log
scenes: "matchmaker-log"
description: "A matchmaker keeps one configuration for each round and ignores a request that comes too late."
---

What is the state of a matchmaker, and what does it do with a message?

<div data-scene="matchmaker-log"><p class="aside">The animation needs JavaScript.</p></div>

**A matchmaker stores one configuration for each round, and it ignores a request for a round that
is not above every round in its log.** It has no client value and no vote for one.

One `MatchA(i, Ci)` does two things. It writes the configuration of round `i`, and it reads all
the lower ones: the answer `MatchB(i, Hi)` has each pair `(j, Cj)` of the log with `j < i`.

## Why ignore a late round?

In the drawing, the proposer of round 3 received the list "`C0` and `C2`", and it uses this list
for its Phase 1. If the matchmaker accepted round 1 after that, `C1` would not be in the list, and
round 3 would not ask it.

So an answer for round 3 is also a promise: no lower round can enter this log. An acceptor makes a
similar promise in Phase 1.

## An empty entry

An empty entry is normal. The proposer of that round never used it, or its message was lost or
came too late.

The paper leaves out the re-sends and the negative answers. It does not say what a matchmaker
writes to its disk. In our reading the log must survive a crash, because the promise must.

<aside class="callout" data-tag="In paros">

The [`Matchmaker`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/matchmaker.rs) stores its record on disk before it answers, and it sends a
`MatchRefusal` in place of silence. A long answer comes in pages ([departure M10](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md)).

</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../gc-how/">How does a matchmaker forget an old configuration?</a></nav>

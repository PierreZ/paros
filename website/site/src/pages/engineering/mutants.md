---
layout: ../../layouts/Doc.astro
kicker: Engineering
section: engineering/
title: Mutants and assertions
description: cargo-mutants changes the core one edit at a time, and a test must fail for each edit. Hard assertions, on in release, stop the process at a broken state. The score below is of a dated run.
---

## The problem

A green suite says that the code passes the tests. It does not say that the tests would see a
bug.

## Mutation testing of the code

[cargo-mutants](https://mutants.rs/) makes one small edit to the core at a time: a function that
returns a default, a `>` that becomes `>=`. For each edit, a test must fail. An edit that every
test passes is a **survivor**, and it gets the test that sees it.

Each night, the edits of the lines that main changed run; before a release, every edit of the core
runs, one group of modules at a time.
A survivor fails the run. There is no allow list
([`scripts/mutants.sh`](https://github.com/PierreZ/paros/blob/main/scripts/mutants.sh)).

The first complete run of every shard: Mutants run
[44867488746](https://github.com/PierreZ/paros/actions/runs/44867488746) on `c2a456a`,
2026-11-21.

<div class="strip" aria-label="Mutants run 44867488746">
  <div><span class="k">Viable mutants</span><span class="v">2,466</span></div>
  <div><span class="k">Caught</span><span class="v">2,160</span></div>
  <div><span class="k">Score</span><span class="v">87.6 %</span></div>
  <div><span class="k">Survivors</span><span class="v">306</span></div>
</div>

## Planted bugs in the walks

The walks have their own mutants, planted in the driver of a walk, never in the core. A planted bug
must fail its oracle: `SkipPersist` sends before the disk write, and `PERSIST_BEFORE_SEND` fails.
`RETAINED_BYTES` has no planted bug: its unit tests and the mutants of the core test it.

## Hard assertions

`paros-consensus` stops at a broken state: `assert!`, on in release, after TigerBeetle's Tiger
Style. `ColocatedNode::assert_invariants` runs at boot and at each public entry that changes
state.

<aside class="callout" data-tag="What it does not do">
<ul>
<li>A pull request runs no mutant. The nightly run judges the lines after they merge.</li>
<li>An assertion never judges what a correct peer or client can send: that gets a result, never a panic.</li>
<li>The score above is of one dated run. The next full run gives the next score.</li>
</ul>
</aside>

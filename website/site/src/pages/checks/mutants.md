---
layout: ../../layouts/Doc.astro
kicker: The checks
section: checks/
title: Would a test see a bug?
description: cargo-mutants changes the core one edit at a time, and a test must fail for each edit. Hard assertions, on in release, stop the process at a broken state.
---

## The problem

A green suite says that the code passes the tests. It does not say that the tests would see a
bug.

## Mutation testing of the code

[cargo-mutants](https://mutants.rs/) makes one small edit to the core at a time: a function that
returns a default, a `>` that becomes `>=`. For each edit, a test must fail. An edit that every
test passes is a **survivor**, and it gets the test that sees it.

Each pull request runs the edits of the lines of the core that it changes.
A survivor fails the run. There is no allow list
([`scripts/mutants.sh`](https://github.com/PierreZ/paros/blob/main/scripts/mutants.sh)).

## Planted bugs in the walks

The walks have their own mutants, planted in the driver of a walk, never in the core. A planted bug
must fail its oracle: `SkipPersist` sends before the disk write, and `PERSIST_BEFORE_SEND` fails.
`RETAINED_BYTES` has no planted bug: its unit tests and the mutants of the core test it.

[What the core promises](../claims/) lists each oracle with its planted bugs.

## Hard assertions

`paros-consensus` stops at a broken state: `assert!`, on in release, after TigerBeetle's Tiger
Style. `ColocatedNode::assert_invariants` runs at boot and at each public entry that changes
state.

<aside class="callout" data-tag="What it does not do">
<ul>
<li>Only the lines that a pull request changes are mutated. Code that no pull request touches is not judged again.</li>
<li>An assertion never judges what a correct peer or client can send: that gets a result, never a panic.</li>
</ul>
</aside>

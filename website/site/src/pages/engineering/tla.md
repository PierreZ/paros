---
layout: ../../layouts/Doc.astro
kicker: Engineering
section: engineering/
title: TLA+ models
description: No code before its model. TLC checks each rule of paros on a small instance, each rule has a control that must fail without it, and each guard of each model is mutated to test the checks.
---

## The problem

A Paxos rule is easy to get wrong. Prose can miss one order of messages or one crash between two
writes, and a test finds only the orders that it runs.

## The rule

**No code before its model.** Each Paxos flavor has a TLA+ model in
[`specs/tla/`](https://github.com/PierreZ/paros/tree/main/specs/tla) before Rust is built on it.
A change to the protocol of a paper needs a model first.

## How a model is checked

Each line of a folder's `checks.txt` names a TLC run and its result, `pass` or `violation`. A
**control** turns one rule off and must give a violation, so the rule is necessary. A **reach**
check must find a state that a rule judges, so no pass is over an empty space.

```text
nix develop .#tla --command scripts/check-tla.sh          # the checks that CI runs
nix develop .#tla --command scripts/check-tla.sh reads    # one folder
```

The [course](../../paxos/#course) shows the count of states of one run for each lesson.

## Proofs at every size

TLC checks a small instance. The inductive invariants of `decree/` and `multi-paxos/` are also
proved with TLAPS at every size (`DecreeProof.tla`, `MultiPaxosProof.tla`).

## The checks are checked

[`scripts/mutate-tla.py`](https://github.com/PierreZ/paros/blob/main/scripts/mutate-tla.py) sets
each guard of each action to `TRUE`, one at a time, and one check must fail. A survivor fails the
weekly run.

<aside class="callout" data-tag="What it does not do">
<ul>
<li>TLC checks a small instance: a few acceptors, slots and ballots. Only the two proved invariants hold at every size, under the hypotheses of each proof, and on the model, not the Rust.</li>
<li>A check marked <code>long</code> in <code>checks.txt</code> does not run in CI.</li>
<li>A model checks the design, not the Rust. The <a href="../simulation/#each-walk-is-checked-against-its-model">trace checks</a> join the two.</li>
<li>The guard mutants test the models, not the trace specs.</li>
</ul>
</aside>

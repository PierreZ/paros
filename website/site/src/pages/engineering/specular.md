---
layout: ../../layouts/Doc.astro
kicker: Engineering
section: engineering/
title: Specular
description: Agents read the code of paros, model each protocol rule in TLA+, check the model against the walks of the simulation, and try to reproduce each counterexample as a failing test.
---

## The problem

A test finds only the message orders that it runs. A TLA+ model searches every order of a
small instance, but a hand model drifts from the code, and dozens of them cost more than the
code.

## The technique

[Specular](https://github.com/specular-org/Specular)'s agents read the code, write a TLA+ model
of what it does, and validate the model against traces of real runs. TLC searches the model,
and each counterexample goes back to the code as a test that must fail.

**A verdict needs three things:** a check that passes with the rule, a control that fails
without it, and no reproduced counterexample. Runs are postponed until a bigger machine
is there. Until then a simulation judge decides: it passes with the rule and fails without it.

## The traces come from the walks

The seeded [walks](../simulation/) of `consensus-sim` are the trace harness: each walk writes
its steps in Specular's format. Each view must meet its rules (a promise that reports a vote, a
restart), so the traces show every step the rules name. Planted driver bugs that the oracles
miss are the controls that a model must refuse.

```text
nix run .#specular                    # a run: Specular writes its own models
nix run .#specular -- --byom          # a run that starts from the hand models
nix run .#specular -- --assets-only   # only write the traces
```

## Before Specular

The hand TLA+ models, trace specs and TLAPS proofs stay at commit
[commit `301b57d`](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla), and a run can
start from them.

<aside class="callout" data-tag="What it does not do">
<ul>
<li>No run checked the newest rules. Specular runs on demand: a run takes hours and costs agent tokens.</li>
<li>TLC checks a small instance of each model. No invariant is proved at every size.</li>
<li>A model checks what the agents understood of the code, and the walks run the core alone.</li>
</ul>
</aside>

---
layout: ../../layouts/Doc.astro
kicker: Consensus
section: consensus/
title: How it is checked
description: Each flavor of paros-consensus, with its TLA+ model, the trace spec that checks the code against the model, and the walks that run the code with faults on.
---

## The problem

A Paxos bug hides in a rare order of messages or a crash between two writes. A model finds every
order, but it checks the model, not the code.

## The technique

A TLA+ model comes before the code of each flavor. Then seeded walks run the code with faults on,
and TLC checks the trace of each walk against the model. The [Engineering](../../engineering/)
pages show each technique, and the safety case lists each claim of the core.

## Each flavor and its judges

A model folder is in `specs/tla/`. A walk is a `Flavor` of `consensus-sim`, or its own walk where
named. Each flavor of `for_each_flavor!` has its row, or the build fails.

| Flavor | Model | Trace spec | Walks |
|---|---|---|---|
| Single decree | `decree/` | `decree/DecreeTrace.tla` | the decree walk (`src/decree.rs`) |
| Multi-Paxos on a majority and a grid | `multi-paxos/`, `grid-recover/`, `node/` | `node/MultiPaxosTrace.tla` | `multi_paxos`, `compaction`, `grid` |
| Proxy leaders | `proxy-leader/`, `node/` | `node/ProxyLeaderTrace.tla` | `proxies`, `compartments` |
| Batchers | `batcher/` | `batcher/BatcherTrace.tla` | the batcher walk (`src/batcher.rs`) |
| Replicas and the read replica | `compartments/`, `node/` | `node/CompartmentsTrace.tla` | `compartments_compacting` |
| Leaderless reads | `reads/`, `node/` | `node/ReadsTrace.tla` | `lagging_reads` |
| Matchmaker Paxos | `matchmaker/`, `node/` | `node/MatchmakerTrace.tla`, `node/MatchmakerGridTrace.tla` | `matchmakers`, `reconfiguring`; `reconfigured_compartments` (oracles and the early GC control only) |
| Retirement | `node/` | `node/RetireTrace.tla` | `retiring`; `retirement` (oracles only) |
| Matchmaker set handover | `handover/`, `handover-chain/`, `generations/` | `generations/HandoverTrace.tla` | `handover`; `owner_heal` (a starved member healed by a handover of the set to itself); `later_wipe` (a lost disk at a later generation); `retiring_handover` (retirements across handovers, oracles only) |
| Truncation | `truncation/`, `truncation-reconfig/`, `node/` | `node/TruncationTrace.tla` | `compaction` |
| Healing by the journal controller | `retire-fence/`, `node/` | `node/MatchmakerTrace.tla` | `healing` |
| Many writers on a multi-writer journal | `many-writers/`, `node/` | `node/MultiPaxosTrace.tla`, `node/ProxyLeaderTrace.tla` | `many_writers` |
| Disk faults (CTRL) | `node/` | `node/FaultsTrace.tla` | `disk_faults`, `disk_faults_three`, `disk_faults_proxies` |

<aside class="callout" data-tag="What it does not do">
<ul>
<li>TLC checks small instances. TLAPS proves only the agreement of <code>decree/</code> and <code>multi-paxos/</code> at every size.</li>
<li>A walk runs the core alone, with a test driver. No driver that does real I/O is checked.</li>
<li>The walks cover the branches of the core, not the states of a model.</li>
</ul>
</aside>

## In paros

- [`specs/tla/`](https://github.com/PierreZ/paros/tree/main/specs/tla): the models, with
  `checks.txt` in each folder and `scripts/check-tla.sh` to run them.
- [`crates/sim/consensus-sim/`](https://github.com/PierreZ/paros/tree/main/crates/sim/consensus-sim):
  the walks (`tests/flavors.rs`), the trace checks (`tests/traces.rs`), the coverage gate
  (`tests/coverage.rs`) and the planted bugs (`tests/mutants.rs`). Its `AGENTS.md` has the rules.
- [`scripts/mutants.sh`](https://github.com/PierreZ/paros/blob/main/scripts/mutants.sh):
  the mutants of the core.
- The step-through diagrams of the [Paxos pages](../../paxos/) and the
  [course map](../../paxos/#course) show the TLC state count of each lesson's model.

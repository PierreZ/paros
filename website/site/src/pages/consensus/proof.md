---
layout: ../../layouts/Doc.astro
kicker: Consensus
section: consensus/
title: How it is checked
description: Each flavor of paros-consensus, with the walks that run the code with faults on, and the trace view that a model can read.
---

## The problem

A Paxos bug hides in a rare order of messages or a crash between two writes. A model finds every
order, but it checks the model, not the code.

## The technique

Seeded walks run the code with faults on, and oracles judge each step. A flavor with a
trace view also writes some walks as traces. The [Engineering](../../engineering/) pages show each technique.

A [Quint](https://quint-lang.org) model follows each walk with no faulty record, and must allow each
step of the code. In the table, "oracles only" means that the walk writes no trace.

## Each flavor and its judges

A walk is a `Flavor` of `consensus-sim`, or its own walk where named. A trace view is a `Spec`
of `consensus-sim` (`src/cluster/trace.rs`): the steps that a trace keeps and how it names them.
Each flavor of `for_each_flavor!` has its row, or the build fails.

| Flavor | Trace view | Walks |
|---|---|---|
| Single decree | `decree` | the decree walk (`src/decree.rs`) |
| Multi-Paxos on a majority and a grid | `multi_paxos` | `multi_paxos`, `compaction`, `grid`; `lost_member`, `lost_member_direct` (a member of a grid that is down or slow while a client writes, with and without proxy leaders, oracles only) |
| Proxy leaders | `proxy_leader` | `proxies`, `compartments`; `lost_proxy` (a proxy leader that is down, slow or cut off while a client writes, oracles only); `slow_links` (large values keep the links busy, so the clocks wait, oracles only) |
| Batchers | `batcher` | the batcher walk (`src/batcher.rs`) |
| Replicas and the read replica | `compartments` | `compartments_compacting`; `seated_again`, `seated_again_moved` (a replica that loses its disk and comes back empty; oracles only) |
| Leaderless reads | `reads` | `lagging_reads`; `cut_off_reads`, `cut_off_grid_reads` (a member that refuses every read), `silent_grid_reads` (a member that gives no answer, then comes back), `lagging_grid_reads` (a reader on a grid row that missed a move, judged by the seal of each row): all of these oracles only |
| Matchmaker Paxos | `matchmaker`, `matchmaker_grid` | `matchmakers`, `reconfiguring`; `reconfigured_compartments` (oracles and the early GC control only); `removed_leader` (a leader that its own move removes, oracles only) |
| Retirement | `retire` | `retiring`; `retirement`, `slow_learners`, `old_leader`, `behind_replicas` (oracles only) |
| Matchmaker set handover | `handover` | `handover`; `owner_heal` (a starved member healed by a handover of the set to itself); `later_wipe` (a lost disk at a later generation); `retiring_handover` (retirements across handovers, oracles only) |
| Truncation | `truncation` | `compaction` |
| Healing by the journal controller | `matchmaker` | `healing`; `healing_grid` (two dead members of a grid, replaced in one move, oracles only); `healing_grid_handover` (the matchmaker set moves during a heal, oracles only); `retiring` (retirements block a campaign, the controller gives a node a registration; oracles only here, as its trace is in the retirement row) |
| Many writers that claim and release one journal | `multi_paxos`, `proxy_leader` | `many_writers` |
| Disk faults (CTRL) | `faults` | `disk_faults`, `disk_faults_three`, `disk_faults_proxies` |

<aside class="callout" data-tag="What it does not do">
<ul>
<li>A green walk stays inside the model. It does not show that the model is right.</li>
<li>No model has the reads, the proxy leaders or the disk faults. The oracles judge them.</li>
<li>A walk runs the core alone, with a test driver. No driver that does real I/O is checked.</li>
<li>The walks cover the branches of the core, not the states of a model.</li>
</ul>
</aside>

## In paros

- [`docs/walk-traces.md`](https://github.com/PierreZ/paros/blob/main/docs/walk-traces.md): what
  the models and the trace harness give. The hand TLA+ models
  are at [commit `301b57d`](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla).
- [`crates/sim/consensus-sim/`](https://github.com/PierreZ/paros/tree/main/crates/sim/consensus-sim):
  the walks (`tests/flavors.rs`), the trace harness (`src/harness.rs`, `tests/harness.rs`),
  the coverage gate (`tests/coverage.rs`) and the planted bugs (`tests/mutants.rs`). Its
  `AGENTS.md` has the rules.
- [`scripts/mutants.sh`](https://github.com/PierreZ/paros/blob/main/scripts/mutants.sh):
  the mutants of the core.

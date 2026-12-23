---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: taxonomy
scenes: "taxonomy"
description: Seven approaches in two classes. Each one is unsafe, unavailable or both in some scenario.
---

The authors tested practical systems with injected faults: ZooKeeper, LogCabin, etcd and a Paxos-based system. They also analyzed techniques
of earlier research and of proprietary systems (section 2.3).

<div data-scene="taxonomy"><p class="aside">The animation needs JavaScript.</p></div>

**Every approach of today loses data, returns corrupted data or becomes unavailable in some scenario, although a
correct copy of each entry exists.**

Table 1 of the paper, first the results in Figure 1:

| Class | Approach | (i) | (ii) | (iii) | (iv) | (v) | (vi) |
|---|---|---|---|---|---|---|---|
| Oblivious | NoDetection | E | E | E | E | E | E |
| Oblivious | [Crash](../crash/) | U | C | U | C | U | U |
| Oblivious | [Truncate](../truncate/) | C | L | C | L | L | L |
| Oblivious | [DeleteRebuild](../truncate/) | C | L | C | L | L | L |
| Aware | [MarkNonVoting](../mark-non-voting/) | U | C | U | C | U | U |
| Aware | [Reconfigure](../reconfigure-and-bft/) | U | C | U | C | U | U |
| Aware | [Byzantine FT](../reconfigure-and-bft/) | U | C | U | U | U | U |
| Aware | CTRL | C | C | C | C | C | C |

E: returns corrupted data, L: data loss, U: unavailable, C: correct. Now the
properties: safety, availability, performance, no intervention, no extra nodes, fast recovery and low complexity.

| Approach | Safety | Avail. | Perf. | No interv. | No extra nodes | Fast recov. | Low compl. |
|---|---|---|---|---|---|---|---|
| NoDetection | ✗ | ✓ | ✓ | ✓ | ✓ | n/a | ✓ |
| Crash | ✓ | ✗ | ✓ | ✗ | ✓ | n/a | ✓ |
| Truncate | ✗ | ✓ | ✓ | ✓ | ✓ | ✗ | ✓ |
| DeleteRebuild | ✗ | ✓ | ✓ | ✗ | ✓ | ✗ | ✓ |
| MarkNonVoting | ✗ | ✗ | ✓ | ✓ | ✓ | ✗ | ✓ |
| Reconfigure | ✓ | ✗ | ✓ | ✗ | ✗ | ✗ | ✓ |
| Byzantine FT | ✓ | ✗ | ✗ | ✓ | ✗ | n/a | ✗ |
| CTRL | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |

## The two classes

- **Protocol-oblivious**: the faulty node acts alone, with no knowledge of the protocol. The action meets the distributed
  protocol in unsafe ways.
- **Protocol-aware**: the approach uses some knowledge of the protocol. All of them except CTRL do not use it
  correctly.

The taxonomy is not complete, but the authors saw no other approach. It applies to snapshots and
metainfo too.

## NoDetection

The simplest reaction is none: the system trusts its storage. Some prototype Paxos systems have no checksums on
their disk data, and LogCabin has none on its snapshots. Then a client can get corrupted data.

Deployed
systems do use checksums for most of their data.

## The goal

A good recovery uses the redundant copies and the rules of the protocol. It also needs no manual work and is fast.

<aside class="callout" data-tag="In paros">
<p>paros follows the CTRL row, <a href="https://github.com/PierreZ/paros/blob/main/docs/analysis/storage/ctrl-multipaxos-restatement.md">restated for Multi-Paxos</a>: a <code>Promise</code> reports
a damaged slot as <code>faulty</code>, never as empty.</p>
</aside>

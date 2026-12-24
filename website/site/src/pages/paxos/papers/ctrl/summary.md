---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: summary
scenes: "summary"
description: The storage layer finds and names each fault, the leader repairs itself, and then it repairs the followers.
---

CTRL has many parts. Figure 6 of the paper shows them together: what each node does from its boot to
normal operation.

<div data-scene="summary"><p class="aside">The animation needs JavaScript.</p></div>

**The [storage layer](../storage-layer/) finds each fault and gives its identifier. Then the leader
repairs itself, from its own log or from the followers, and at last it repairs the followers.**

| Box | Who and when | What |
|---|---|---|
| boot | each node | scans its log and snapshots, fills `faulty_chunks` and `faulty_entries` |
| A | the leader, during its recovery | repairs its [chunks](../snapshot-chunks/): from its own log if the log is not garbage collected, else from the followers. Repairs its entries with [three answers](../three-answers/). It [waits](../wait/) until both lists are empty |
| B | a follower, at that time | answers with a correct chunk or ignores the query; answers `have`, `dontHave` or `haveFaulty` for an entry |
| C | the leader, in normal operation | adds the correct chunks and entries to its requests; if it does not have the chunk, it installs its latest snapshot |
| D | a follower, in normal operation | fixes its items, and adds its two lists to its responses |

The two recoveries are separate. The leader has all committed data, so
[the repair of a follower](../fix-followers/) is simple, and it is a part of the normal replication.

## The techniques (Table 3)

| | Local storage | Distributed recovery |
|---|---|---|
| **Log** | granularity: entry; [identifier](../identify/): ⟨*epoch, index*⟩; [crash-corruption disentanglement](../crash-or-corruption/) | [global-commitment determination](../determine-commitment/) to fix the leader; the leader fixes the followers |
| **Snapshot** | granularity: chunk; identifier: ⟨*snap-index, chunk#*⟩; no entanglement | [leader-initiated identical snapshots](../identical-snapshots/); chunk-based recovery |
| **Metainfo** | granularity: file; identifier: n/a; no entanglement | none (only internal redundancy) |

<aside class="callout" data-tag="In paros">
<p>paros has the "Log" and "Metainfo" rows, and not the "Snapshot" row. It also truncates nothing in
case 2: it decides a <code>Noop</code> at that one slot
(<a href="https://github.com/PierreZ/paros/blob/main/docs/analysis/storage/ctrl-multipaxos-restatement.md"><code>ctrl-multipaxos-restatement.md</code></a>,
R3).</p>
</aside>

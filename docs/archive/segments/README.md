# Segments, removed on 2026-12-02

Pierre removed segments from `paros-consensus` on 2026-12-02. The goal is one stable version of
the core with Matchmaker Paxos and Compartmentalized Paxos only ("Keep matchmaker and
compartmentalized"; plan <https://claude.ai/artifact/TcGjbWc1kWU5VFRzftjTB7>, table "The work
in order"). Nothing in the crate read the chain of segments, and the `Roll` changed only fields
of the journal state. The parts that give segments a value (the move with no copy, M3 to M8 of
§4.7.5) were not built. Without them, a new member copies the retained log through the
catch-up, which is what Matchmaker Paxos does.

The design of segments is [`04-7-segments.md`](04-7-segments.md) of this folder. It was §4.7 of
`docs/architecture/`, and it is history now. The knowledge card of the concept, with its sources,
is [`card.md`](card.md); it left `docs/knowledge/concepts/` with the code.

The code is in the history of `main`: commit `3a02fe0` holds all of it. Read a file with
`git show 3a02fe0:<path>`, or check that commit out.

## What was removed

Three pull requests, in order:

1. **The move of a segment to a new set of machines** (D12, D13): the cut of a leader of a new
   set (`cut_for_new_set`), the round of a `Roll` that names machines (`Keepers`, `named_at`),
   `Config::segment_replicas`, the consensus-sim flavor `segment-move` with the oracle
   `TAIL_KEPT` and the mutant `NoCut`, and the models `segment-move/`, `segment-cut/`,
   `segment-join/` and `segment-order/`. The join of a new member (D14, PR #1618 (join of a new
   member)) was never merged.
2. **The replica of a segment** (R6): `Replica::bind_segment`, `ReplicaNode::join_segment`,
   `JoinRefusal`, `LogRead::Sealed`, `ReplicaReady::sealed_reads`,
   `JournalState::is_well_formed`, and the segments of `specs/tla/compartments/`. A
   `ReplicaNode` keeps the whole log again.
3. **The `Roll`, the chain and the publisher**:
   - `journal/segment.rs` (`Roll`, `SegmentId`, `Segment`, `ReplicaSet`), `Command::Roll`, the
     fields `segment` and `replicas` of `JournalState`, `Outcome::Rolled` and
     `Outcome::RollIgnored`; `node/roll.rs` (`ColocatedNode::roll`, `RollResult`,
     `RollRefusal`, `tail_segment`) and `Recovery::pending`.
   - `journal/chain.rs` (`Chain`, `SegmentRecord`, `Opening`, `merge_chain`),
     `matchmaker/chain.rs` (`Matchmaker::publish_segment`, `segment_ack`, `chain`),
     `SegmentPublish`, `SegmentAck`, `JournalScalars::segments` and the merge of the chain in
     the handover; `publisher.rs` (`Publisher`), `node/chain.rs` (`on_segment_ack`,
     `resend_segment_publishes`) and `Ready::segment_publishes`.
   - Claim 10 of `models/handover.rs` (the chain crosses a handover).
   - consensus-sim: the flavor `segments` (`Steer::Rolling`), the oracle `CHAIN_TRUE`, the
     mutants `EarlyPublish` and `CorruptTrimSegment`, and the reach sites of the `Roll`.
   - The TLA+ models `segment-roll/` and `multi-paxos-roll/`, and the chain of
     `handover-scalars/` (`ChainTrue`, `ChainCarried`, `ChainGrows` and their controls).
   - Stage 8 of the example `grow`, the `Roll` and the chain of the wasm engine, and the segments
     part of chapter 7 of the Paxos tour on the site.

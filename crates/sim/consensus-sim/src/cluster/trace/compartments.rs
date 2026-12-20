//! The read replica events of a cluster walk, for
//! `hand-tla-final:specs/tla/node/CompartmentsTrace.tla`: the log of `MultiPaxosTrace`,
//! the floors of `TruncationTrace` and the read replica of
//! `hand-tla-final:specs/tla/node/Node.tla` (#1231 (traced walks reach the rules)).
//!
//! A read replica is recorded by the driver loop of the cluster
//! (`Cluster::drain_replica`): a `WriteOp::Learned` (`ReplicaLearn`), a floor
//! it wrote (`ReplicaFloor`), each slot its walk folded (`ReplicaApply`)
//! and at a boot (`ReplicaBoot`, the fold after `ReplicaNode::new`). The
//! client reads (`ReadStart`, `ReadAck`, `ReadFold`, `ReadServe`) and the
//! writes that completed (`Applied`) are the events of `reads.rs`.

use paros_consensus::{NodeId, WriteOp};

use super::{ClusterEvent, Cmd};

/// The replica steps of `CompartmentsTrace`.
pub(super) fn keeps(event: &ClusterEvent) -> bool {
    matches!(
        event,
        ClusterEvent::ReplicaLearn { .. }
            | ClusterEvent::ReplicaApply { .. }
            | ClusterEvent::ReplicaFloor { .. }
            | ClusterEvent::ReplicaBoot { .. }
            | ClusterEvent::ReadStart { .. }
            | ClusterEvent::ReadAck { .. }
            | ClusterEvent::ReadFold { .. }
            | ClusterEvent::ReadServe { .. }
            | ClusterEvent::Applied { .. }
    )
}

/// The steps of the writes of one batch of `replica` that come before the
/// slots the batch folds (`before`: what it learned and a jump to a trim
/// point, which the walk folds from), or after them (a compaction, which
/// follows the walk).
pub(in crate::cluster) fn replica_writes(
    replica: NodeId,
    writes: &[WriteOp],
    before: bool,
) -> Vec<ClusterEvent> {
    writes
        .iter()
        .filter_map(|op| match op {
            WriteOp::Learned {
                slot,
                ballot,
                command,
            } if before => Some(ClusterEvent::ReplicaLearn {
                replica,
                slot: *slot,
                ballot: *ballot,
                cmd: Cmd::of(command),
            }),
            WriteOp::TrimmedTo { point: floor, .. } if before => Some(ClusterEvent::ReplicaFloor {
                replica,
                floor: *floor,
                jump: true,
            }),
            WriteOp::Truncate { first: floor, .. } if !before => Some(ClusterEvent::ReplicaFloor {
                replica,
                floor: *floor,
                jump: false,
            }),
            WriteOp::Report(watermark) if !before => Some(ClusterEvent::ReplicaReport {
                replica,
                watermark: *watermark,
            }),
            _ => None,
        })
        .collect()
}

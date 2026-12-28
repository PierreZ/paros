//! A replica and the former store of its place: an earlier machine had the
//! place, and came back with its disk ([`ReplicaNode::hear_former`]).

use super::*;
use crate::membership::ReplicaId;

/// The former store of replica 10 holds the slots that replica 10 of `tier`
/// learned, and the place has a new, empty store now.
fn replaced(tier: &mut Tier) -> ReplicaNode {
    let place = ReplicaId(0);
    let former = ReplicaNode::new(place, &tier.disks[0], Limits::DEFAULT);
    tier.disks[0] = MemStorage::new(config(10));
    tier.replicas[0] = ReplicaNode::new(place, &tier.disks[0], Limits::DEFAULT);
    tier.applied[0].clear();
    former
}

/// Replica 10 hears what `former` holds, again and again until it asks for
/// nothing more, and the two exchange messages. No other peer runs.
fn gives_back(tier: &mut Tier, former: &mut ReplicaNode) {
    for _ in 0..8 {
        tier.replicas[0].hear_former(former.replica().first_unchosen());
        loop {
            let asked = tier.drain_replica(0);
            if asked.is_empty() {
                break;
            }
            for (to, request) in asked {
                assert_eq!(to, NodeId(10), "it asks the former store alone");
                former.step(request);
            }
            for (_, answer) in sent_all(former) {
                tier.replicas[0].step(answer);
            }
        }
    }
}

/// Every node and every other replica is away: the former store is the only
/// one that holds the slots.
#[test]
fn a_replica_learns_from_the_former_store_of_its_place() {
    let mut tier = Tier::new();
    tier.elect();
    for seq in 0..3 {
        tier.propose(seq, |_, _| true);
    }
    let mut former = replaced(&mut tier);
    assert_eq!(tier.replicas[0].replica().chosen_index(), None);
    gives_back(&mut tier, &mut former);
    assert_eq!(tier.applied_slots(0), vec![0, 1, 2]);

    // It holds as much now, so it asks for nothing more.
    tier.replicas[0].hear_former(former.replica().first_unchosen());
    assert_eq!(tier.drain_replica(0), Vec::new());
}

/// The former store dropped the start of the log: it gives its trim point and
/// the state there, then the slots after it.
#[test]
fn a_replica_takes_the_trim_point_of_the_former_store_of_its_place() {
    let mut tier = Tier::new();
    tier.elect();
    tier.claim(|_, _| true);
    for seq in 0..=2 {
        tier.write(1, seq, |_, _| true);
    }
    let _ = tier.nodes[0].propose_anonymous_control(Control::Truncate {
        leader: LeaderUuid(1),
        up_to: Seq(2),
        seen: Seq(u64::MAX),
    });
    let q = tier.drain_node(0);
    tier.deliver(q, |_, _| true);
    let mut former = replaced(&mut tier);
    assert_eq!(former.first_slot(), Slot(3));
    gives_back(&mut tier, &mut former);
    assert_eq!(tier.replicas[0].first_slot(), Slot(3));
    assert_eq!(
        tier.replicas[0].replica().journal(),
        former.replica().journal()
    );
}

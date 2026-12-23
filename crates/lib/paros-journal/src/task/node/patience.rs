//! How long a node waits for a leader before it campaigns.
//!
//! The core leaves the election timeout to its driver
//! (`ColocatedNode::needs_election_timeout`). A campaign that reads a long
//! log takes many round trips (`docs/knowledge/concepts/paging-a-campaign.md`),
//! and a node of the pool may miss it: its messages are lost, or it promised
//! a higher ballot. That node hears no leader, campaigns at a higher ballot,
//! and the first campaign starts over. With one fixed range of timeouts, a few
//! such nodes can keep the journal without a leader for ever. So a node doubles its
//! range for each campaign that brought no leader, up to
//! [`Tunables::election_doublings`](crate::config::Tunables::election_doublings)
//! times, and takes the first range again once a leader lasts.
//!
//! A leader lasts once its beats at one ballot span the high end of the
//! first range. A leader that resigns at once does not count: a node
//! outside its own configuration does that when it wins, so that a member
//! campaigns next, and that member needs the other nodes to stay quiet. A
//! resignation sends nothing, so a follower that still believes in a leader
//! proves nothing: only a later beat does. A beat proves it also to a node
//! that promised a higher ballot and refuses the beat: the leader works
//! without that node, and only a new campaign brings the node back.
//!
//! A leader waits for its own stalled slot too, and opens a new round when it
//! stays. It counts its own leadership only up to the tick when its log moved
//! last. So rounds that end before they choose anything get longer and
//! longer, and the acceptors have time to work off the messages of the
//! earlier rounds. A round that chose something is no lost campaign: the next
//! one waits no longer. On a grid with one acceptor down, a leader needs a new
//! round for each slot of the dead column, and each round does its work.
//!
//! Each timeout that a node outside the configuration of its next campaign
//! draws while it does not lead is in the widest range, whatever its own
//! campaigns were, and the node draws again when it goes into or out of that
//! configuration. While it leads, it draws in the range of a member: a leader
//! waits for its own stalled slot, not for a campaign. A member that lost
//! campaigns waits no longer than the widest range, and campaigns before the
//! node outside. With its own doublings, a node outside the configuration
//! that lost fewer campaigns than the members would win each election and
//! resign each time, and the members would wait longer and longer.

use paros_consensus::{Ballot, Slot};

/// The campaigns of one node since it last knew a leader that lasted.
#[derive(Debug)]
pub(super) struct Patience {
    /// The first range of the timeouts, in ticks.
    first: (u64, u64),
    /// How many times the node doubles that range at most.
    limit: u32,
    /// The round of its latest campaign.
    latest: u64,
    /// How many campaigns it opened.
    campaigns: u32,
    /// The leader that it heard last: its round and node, and the tick of
    /// its first beat.
    leader: Option<(Ballot, u64)>,
    /// The latest round that this node led, with its chosen prefix when it
    /// won and now.
    log: Option<(u64, Option<Slot>, Option<Slot>)>,
}

impl Patience {
    /// A node that starts at `ballot`, the ballot that its storage holds:
    /// it counts no campaign of an earlier run.
    pub(super) fn new(first: (u64, u64), limit: u32, ballot: Ballot) -> Self {
        Self {
            first,
            limit,
            latest: ballot.round,
            campaigns: 0,
            leader: None,
            log: None,
        }
    }

    /// The node leads at `ballot`, and its chosen prefix ends at `chosen`.
    pub(super) fn chose(&mut self, ballot: Ballot, chosen: Option<Slot>) {
        match &mut self.log {
            Some((round, _, now)) if *round == ballot.round => *now = chosen,
            log => *log = Some((ballot.round, chosen, chosen)),
        }
    }

    /// The node operates at `ballot`, a ballot of its own: a campaign, if
    /// its round is new. A move of a leader keeps the round. A campaign that
    /// follows a round of this node that chose something counts for nothing.
    pub(super) fn campaigned(&mut self, ballot: Ballot) {
        if ballot.round > self.latest {
            let led = std::mem::replace(&mut self.latest, ballot.round);
            if let Some((round, won, now)) = self.log
                && round == led
                && now > won
            {
                return;
            }
            self.campaigns = self.campaigns.saturating_add(1);
            if self.doublings() > 0 {
                probe!(
                    reachable,
                    "paros-journal: a node waits longer after a lost campaign"
                );
            }
        }
    }

    /// At tick `now` the leader at `ballot` proves that it led until tick
    /// `proved`: the node heard a beat of it, which proves `now`, or is that
    /// leader, which proves the tick when its log moved last. A beat below
    /// the ballot of a leader heard before is late, and counts for nothing.
    /// Returns whether that leader lasts and the node waited longer than the
    /// first range until now: it then draws a new timeout.
    pub(super) fn led(&mut self, ballot: Ballot, now: u64, proved: u64) -> bool {
        let same = |leader: &Ballot| (leader.round, leader.node) == (ballot.round, ballot.node);
        let since = match &self.leader {
            Some((leader, since)) if same(leader) => *since,
            Some((leader, _)) if ballot < *leader => return false,
            _ => {
                self.leader = Some((ballot, now));
                now
            }
        };
        if proved.saturating_sub(since) < self.first.1 {
            return false;
        }
        let waited = self.doublings() > 0;
        self.campaigns = 0;
        waited
    }

    /// The range of the next timeout, in ticks. The first campaign waits
    /// the first range for its own answers. A `spare`, a node outside the
    /// configuration it knows that does not lead, waits the widest range.
    pub(super) fn range(&self, spare: bool) -> (u64, u64) {
        let doublings = if spare { self.limit } else { self.doublings() };
        let factor = 1_u64.checked_shl(doublings).unwrap_or(u64::MAX);
        let (low, high) = self.first;
        (low.saturating_mul(factor), high.saturating_mul(factor))
    }

    /// How many times the node doubles its range now.
    fn doublings(&self) -> u32 {
        self.campaigns.saturating_sub(1).min(self.limit)
    }
}

#[cfg(test)]
mod tests {
    use paros_consensus::NodeId;

    use super::*;

    const FIRST: (u64, u64) = (10, 20);

    fn ballot(round: u64, node: u64, step: u64) -> Ballot {
        Ballot {
            round,
            node: NodeId(node),
            step,
        }
    }

    /// Node 1, which starts at round 3 and then campaigned `campaigns`
    /// times.
    fn after(campaigns: u64) -> Patience {
        let mut patience = Patience::new(FIRST, 5, ballot(3, 1, 0));
        patience.campaigned(ballot(3, 1, 0));
        for round in 4..4 + campaigns {
            patience.campaigned(ballot(round, 1, 0));
        }
        patience
    }

    #[test]
    fn each_lost_campaign_doubles_the_range_up_to_a_limit() {
        assert_eq!(after(0).range(false), FIRST);
        assert_eq!(after(1).range(false), FIRST);
        assert_eq!(after(2).range(false), (20, 40));
        assert_eq!(after(4).range(false), (80, 160));
        assert_eq!(after(6).range(false), (320, 640));
        assert_eq!(after(100).range(false), (320, 640));
    }

    #[test]
    fn a_node_outside_its_configuration_waits_the_widest_range() {
        // Five doublings at most: a member that lost every campaign waits
        // no longer than a node outside the configuration.
        assert_eq!(after(0).range(true), (320, 640));
        assert_eq!(after(100).range(true), after(100).range(false));
        let mut patience = after(3);
        assert!(!patience.led(ballot(7, 8, 0), 100, 100));
        assert!(patience.led(ballot(7, 8, 0), 120, 120));
        assert_eq!(patience.range(true), (320, 640));
    }

    #[test]
    fn a_move_at_the_ballot_of_a_campaign_is_no_campaign() {
        let mut patience = after(2);
        for step in 0..3 {
            patience.campaigned(ballot(5, 1, step));
        }
        assert_eq!(patience.range(false), (20, 40));
    }

    #[test]
    fn a_leader_that_resigns_at_once_ends_no_wait() {
        let mut patience = after(3);
        // Leaders 7.8 and 7.9 beat for a few ticks each. The node hears 7.9
        // at a tick when 7.8 would have lasted.
        assert!(!patience.led(ballot(7, 8, 0), 100, 100));
        assert!(!patience.led(ballot(7, 8, 0), 102, 102));
        assert!(!patience.led(ballot(7, 9, 0), 120, 120));
        assert!(!patience.led(ballot(7, 9, 0), 139, 139));
        assert_eq!(patience.range(false), (40, 80));
    }

    #[test]
    fn a_late_beat_of_an_earlier_leader_hides_no_leader() {
        let mut patience = after(3);
        assert!(!patience.led(ballot(7, 8, 0), 100, 100));
        assert!(!patience.led(ballot(6, 9, 0), 110, 110));
        assert!(patience.led(ballot(7, 8, 0), 120, 120));
        assert_eq!(patience.range(false), FIRST);
    }

    #[test]
    fn a_leader_whose_log_stalls_ends_no_wait() {
        let mut patience = after(3);
        // The log stalled before this leadership, and it stalls in it.
        assert!(!patience.led(ballot(8, 1, 0), 100, 80));
        assert!(!patience.led(ballot(8, 1, 0), 160, 101));
        assert_eq!(patience.range(false), (40, 80));
        // The log moves 20 ticks after the leadership started.
        assert!(patience.led(ballot(8, 1, 0), 161, 120));
        assert_eq!(patience.range(false), FIRST);
    }

    #[test]
    fn a_round_that_chose_something_is_no_lost_campaign() {
        let mut patience = after(2);
        assert_eq!(patience.range(false), (20, 40));
        // Round 5 wins and chooses slot 7: round 6 waits no longer.
        patience.chose(ballot(5, 1, 0), Some(Slot(6)));
        patience.chose(ballot(5, 1, 1), Some(Slot(7)));
        patience.campaigned(ballot(6, 1, 0));
        assert_eq!(patience.range(false), (20, 40));
        // Round 6 wins and chooses nothing, round 7 does not win.
        patience.chose(ballot(6, 1, 0), Some(Slot(7)));
        patience.campaigned(ballot(7, 1, 0));
        assert_eq!(patience.range(false), (40, 80));
        patience.campaigned(ballot(8, 1, 0));
        assert_eq!(patience.range(false), (80, 160));
    }

    #[test]
    fn a_leader_that_lasts_gives_the_first_range_back() {
        let mut patience = after(3);
        assert!(!patience.led(ballot(7, 8, 0), 100, 100));
        // Its moves are steps of one ballot: the leader is the same.
        assert!(!patience.led(ballot(7, 8, 1), 119, 119));
        assert!(patience.led(ballot(7, 8, 1), 120, 120), "one new draw");
        assert_eq!(patience.range(false), FIRST);
        assert!(!patience.led(ballot(7, 8, 1), 121, 121));
        // The next campaign waits the first range again.
        patience.campaigned(ballot(8, 1, 0));
        assert_eq!(patience.range(false), FIRST);
    }
}

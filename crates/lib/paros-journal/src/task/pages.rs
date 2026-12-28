//! The pages of the chosen log on their way to each peer.
//!
//! A learner that is behind says so at each beat, and a peer answers with a page
//! of the chosen log. On a slow link the page takes longer than a beat, so
//! the peer would put the same page in the link again at each of them. A
//! page goes again only once nothing moves on the link, or once the link
//! carried so much since that the first copy is lost
//! ([`Moving::most`]). A page whose first slot is in none of the pages
//! on their way goes at once: a learner that lost an old record asks for it
//! while a later page is on its way, and can use none of the two before it
//! has both. A record that is damaged after its page arrived waits like a lost
//! page (L42 of `docs/design/known-limits.md`). A page of the client table is
//! not held back: a learner asks for one only once it jumps to a trim point.

use std::collections::BTreeMap;
use std::ops::RangeInclusive;

use paros_consensus::links::Moving;
use paros_consensus::{Message, Slot};

use crate::config::Address;

/// A page that went to a peer.
#[derive(Debug)]
struct Sent {
    slots: RangeInclusive<Slot>,
    /// What the link had carried then: `None` until the link is seen to move.
    at: Option<u64>,
}

/// For each peer, the pages that went to it while its link moves.
#[derive(Debug, Default)]
pub(crate) struct Pages(BTreeMap<Address, Vec<Sent>>);

impl Pages {
    /// Whether `message` goes to `to`: `moving` is the link with it, while
    /// data moves on it. A message that is no page always goes.
    pub(crate) fn goes(&mut self, to: &Address, message: &Message, moving: Option<Moving>) -> bool {
        let Message::CatchUpResponse { entries, .. } = message else {
            return true;
        };
        let (Some(first), Some(last)) = (entries.keys().next(), entries.keys().next_back()) else {
            return true;
        };
        let sent = self.0.entry(to.clone()).or_default();
        if let Some(Moving { carried, most }) = moving {
            // A count that fell is a new connection: its pages are lost.
            sent.retain_mut(|page| {
                let at = *page.at.get_or_insert(carried);
                carried >= at && carried - at < most
            });
            if sent.iter().any(|page| page.slots.contains(first)) {
                probe!(
                    reachable,
                    "paros-journal: no second copy of a page while the first moves"
                );
                return false;
            }
        } else {
            sent.clear();
        }
        sent.push(Sent {
            slots: *first..=*last,
            at: moving.map(|link| link.carried),
        });
        true
    }
}

#[cfg(test)]
mod tests {
    use paros_consensus::journal::Command;
    use paros_consensus::{Ballot, NodeId};

    use super::*;

    fn goes(pages: &mut Pages, slot: u64, moving: Option<u64>) -> bool {
        let message = Message::CatchUpResponse {
            from: NodeId(1),
            entries: [(Slot(slot), (Ballot::zero(), Command::Noop))].into(),
            ends: None,
        };
        let moving = moving.map(|carried| Moving { carried, most: 400 });
        pages.goes(&Address::from("node-2"), &message, moving)
    }

    #[test]
    fn a_page_goes_again_only_once_its_first_copy_is_through_or_lost() {
        let mut pages = Pages::default();
        assert!(goes(&mut pages, 4, None));
        assert!(!goes(&mut pages, 4, Some(1000)));
        assert!(!goes(&mut pages, 4, Some(1399)));
        // All that could wait on the link went by: it is lost.
        assert!(goes(&mut pages, 4, Some(1400)));
        assert!(!goes(&mut pages, 4, Some(1500)));
        // A new connection lost what was on the old one.
        assert!(goes(&mut pages, 4, Some(20)));
        // Nothing moves.
        assert!(goes(&mut pages, 4, None));
    }

    #[test]
    fn the_next_page_goes_while_the_link_moves() {
        let mut pages = Pages::default();
        assert!(goes(&mut pages, 4, Some(10)));
        assert!(goes(&mut pages, 5, Some(20)));
        assert!(!goes(&mut pages, 5, Some(30)));
    }

    #[test]
    fn an_old_page_goes_while_a_later_one_moves() {
        let mut pages = Pages::default();
        assert!(goes(&mut pages, 32, None));
        assert!(goes(&mut pages, 6, Some(10)), "the learner lost slot 6");
        assert!(!goes(&mut pages, 32, Some(20)));
        assert!(!goes(&mut pages, 6, Some(30)));
    }
}

//! The proxy leader's **feedback** ([`ProxyFeedback`]): the highest
//! ballot it heard, from a delegation or a leader's beat (#1564 (journal
//! controller, version 1)).
//! Read-only.

use crate::contract::feedback::ProxyFeedback;

use super::ProxyLeader;

impl ProxyLeader {
    /// What this proxy reports about itself, as plain data
    /// ([`crate::contract::feedback`]).
    #[must_use]
    pub fn feedback(&self) -> ProxyFeedback {
        ProxyFeedback {
            id: self.id(),
            ballot: self.highest(),
        }
    }
}

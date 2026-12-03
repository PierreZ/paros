//! The proxy leader's **feedback** ([`ProxyFeedback`]): the leadership it
//! works for and the pool it may address (#1564 (journal controller,
//! version 1)). Read-only.

use crate::contract::feedback::ProxyFeedback;

use super::ProxyLeader;

impl ProxyLeader {
    /// What this proxy reports about itself, as plain data
    /// ([`crate::contract::feedback`]).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn feedback(&self) -> ProxyFeedback {
        let feedback = ProxyFeedback {
            id: self.id(),
            ballot: self.ballot(),
            pool: self.pool().to_vec(),
        };
        assert!(
            self.acceptors().is_drawn_from(&feedback.pool),
            "a proxy's configuration is drawn from its pool"
        );
        feedback
    }
}

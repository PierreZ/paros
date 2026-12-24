//! The passes of the scrub that a node still owes before it reports its
//! store whole (departure M12).

use crate::ports::Scrubbed;

/// The passes of the scrub over the whole store that must still end
/// ([`crate::ports::Storage::scrub`]) before the node reports its store
/// whole.
pub(super) struct Passes {
    /// One after the load, whose first pass starts at the open, and after
    /// the store knew of damage ([`Scrubbed::Damage`]). Two after the node
    /// left or joined its configuration: the pass under way began before.
    owed: u8,
    /// The node was out of its configuration at its last scrub.
    spare: bool,
}

impl Passes {
    /// The passes of a node that just loaded its store.
    pub(super) fn after_load(spare: bool) -> Self {
        Self { owed: 1, spare }
    }

    /// The node scrubs, and it is a `spare` or a member. Returns whether
    /// something waits for the end of a pass: a move waits only for the pass
    /// that a spare still owes.
    pub(super) fn begin(&mut self, spare: bool) -> bool {
        if spare != self.spare {
            self.spare = spare;
            self.owed = 2;
        }
        spare && self.owes()
    }

    /// Whether the node owes a pass: the report of its store waits for the
    /// end of it.
    pub(super) fn owes(&self) -> bool {
        self.owed > 0
    }

    /// The scrub answered `scrubbed`.
    pub(super) fn end(&mut self, scrubbed: Scrubbed) {
        match scrubbed {
            Scrubbed::Part => {}
            Scrubbed::Pass => self.owed = self.owed.saturating_sub(1),
            // The store is not whole now: a new pass must say so again.
            Scrubbed::Damage => self.owed = self.owed.max(1),
        }
    }

    /// Whether a node that is a `spare` or a member now owes no pass. One
    /// that left or joined since its last scrub starts a new pass at its
    /// next beat: until then its count is a member's.
    pub(super) fn done(&self, spare: bool) -> bool {
        self.owed == 0 && self.spare == spare
    }
}

#[cfg(test)]
mod tests {
    use super::Passes;
    use crate::ports::Scrubbed;

    /// A node that leaves its configuration owes a pass that began after it
    /// left: the end of the pass under way does not count.
    #[test]
    fn a_node_that_leaves_owes_a_pass_that_began_after_it() {
        let mut passes = Passes::after_load(false);
        assert!(!passes.begin(false), "nothing waits for a member");
        passes.end(Scrubbed::Pass);
        assert!(passes.done(false));
        assert!(!passes.done(true), "it left, and scrubbed nothing since");
        assert!(passes.begin(true));
        passes.end(Scrubbed::Pass);
        assert!(!passes.done(true), "this pass began before it left");
        assert!(passes.begin(true));
        passes.end(Scrubbed::Pass);
        assert!(passes.done(true));
        assert!(!passes.begin(true), "nothing waits after the pass");
    }

    /// Known damage takes back the pass that ended, and adds none to those
    /// that a node owes already.
    #[test]
    fn known_damage_owes_one_pass() {
        let mut passes = Passes::after_load(true);
        passes.end(Scrubbed::Pass);
        assert!(passes.done(true));
        for _ in 0..3 {
            passes.end(Scrubbed::Damage);
            assert!(!passes.done(true));
        }
        passes.end(Scrubbed::Part);
        assert!(!passes.done(true));
        passes.end(Scrubbed::Pass);
        assert!(passes.done(true));
    }
}

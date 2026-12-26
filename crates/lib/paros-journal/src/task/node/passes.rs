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
    /// The node is out of its configuration, as [`Passes::stands`] last heard.
    spare: bool,
}

impl Passes {
    /// The passes of a node that just loaded its store.
    pub(super) fn after_load(spare: bool) -> Self {
        Self { owed: 1, spare }
    }

    /// The node is a `spare` or a member now. It says so before each packet that
    /// it takes and before each scrub, because it can join and leave between two
    /// scrubs: it owes a pass for that too.
    pub(super) fn stands(&mut self, spare: bool) {
        if spare != self.spare {
            self.spare = spare;
            self.owed = 2;
        }
    }

    /// Whether something waits for the end of a pass: a move waits only for the
    /// pass that a spare still owes.
    pub(super) fn soon(&self) -> bool {
        self.spare && self.owes()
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
        assert!(!passes.soon(), "nothing waits for a member");
        passes.end(Scrubbed::Pass);
        assert!(!passes.owes());
        passes.stands(true);
        assert!(passes.soon(), "it left, and scrubbed nothing since");
        passes.end(Scrubbed::Pass);
        assert!(passes.soon(), "this pass began before it left");
        passes.stands(true);
        passes.end(Scrubbed::Pass);
        assert!(!passes.owes());
        assert!(!passes.soon(), "nothing waits after the pass");
    }

    /// Known damage takes back the pass that ended, and adds none to those
    /// that a node owes already.
    #[test]
    fn known_damage_owes_one_pass() {
        let mut passes = Passes::after_load(true);
        passes.end(Scrubbed::Pass);
        assert!(!passes.owes());
        for _ in 0..3 {
            passes.end(Scrubbed::Damage);
            assert!(passes.owes());
        }
        passes.end(Scrubbed::Part);
        assert!(passes.owes());
        passes.end(Scrubbed::Pass);
        assert!(!passes.owes());
    }
}

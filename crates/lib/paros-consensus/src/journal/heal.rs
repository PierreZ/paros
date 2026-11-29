//! **The heal of a sealed segment** (R8 of `docs/architecture/04-7-segments.md`
//! §4.7): a change of the replica set of a segment after its `Roll`.
//!
//! The set of a sealed segment can return to an earlier value, so its changes
//! are not add-only: heal `k` of a segment is one single decree over the
//! matchmaker set in force, numbered by the count of heals ([`HealNumber`]).
//! Its value ([`Heal`]) names the set that it changes (the base: the set of
//! heal `k - 1`, or the set that the `Roll` sealed for heal 1) and the new
//! set. A node writes a heal into the chain ([`super::chain`]) only once a
//! Phase-2 quorum of one generation chose it, so every record of a heal is
//! its chosen value, and two records of one heal agree. Its TLA+ model is
//! `specs/tla/heal-chain/`.

use super::segment::ReplicaSet;
use crate::types::{FNV_OFFSET, Fingerprint, NodeId, Weigh, fnv1a};

/// The number of a heal of one segment: `1` for the first, one more for each
/// heal after it. Numbers are dense, so heal `k + 1` follows heal `k`.
/// The version of the set of a sealed segment: 0 for the set the fold
/// gives at its `Roll`, `k` once heal `k` is chosen. A replica stamps its
/// `SegmentHeld` report with the version it knows, and the held tally
/// counts a report only at its own version (`specs/tla/held-reseat/`).
pub type SetVersion = u32;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct HealNumber(pub u32);

impl HealNumber {
    /// The first heal of a segment.
    pub const FIRST: Self = Self(1);

    /// The heal after this one.
    ///
    /// # Panics
    ///
    /// If the number is `u32::MAX`: a segment cannot heal that many times.
    #[must_use]
    pub fn next(self) -> Self {
        let next = Self(
            self.0
                .checked_add(1)
                .expect("a heal number has a successor"),
        );
        assert!(next > self, "the next heal follows this one");
        assert_eq!(next.0 - self.0, 1, "heal numbers are dense");
        next
    }

    /// The heal before this one, `None` for the first.
    ///
    /// # Panics
    ///
    /// If the heal before is not the one this follows: a programmer error.
    #[must_use]
    pub fn previous(self) -> Option<Self> {
        let previous = (self > Self::FIRST).then(|| Self(self.0 - 1));
        assert!(
            previous.is_none_or(|p| p.next() == self),
            "the heal before this one is the one it follows"
        );
        previous
    }
}

/// The value that the decree of one heal chooses: the set that it changes and
/// the set that it gives.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Heal {
    /// The set that the heal changes: the set of the heal before it, or the
    /// set that the `Roll` sealed for the first heal. It ties the heals of a
    /// segment into one sequence of sets (`Based` of `specs/tla/heal-chain/`).
    pub base: ReplicaSet,
    /// The set of the segment after the heal.
    pub replicas: ReplicaSet,
}

impl Weigh for Heal {
    /// The bytes of the node ids of the two sets.
    fn weight(&self) -> u64 {
        let ids = self.base.members().len() + self.replicas.members().len();
        let weight =
            u64::try_from(ids * core::mem::size_of::<NodeId>()).expect("a heal fits in u64");
        assert!(weight > 0, "a heal names at least two sets of one node");
        weight
    }
}

impl Fingerprint for Heal {
    /// An FNV-1a fold over the two sets, in their sorted order, with the
    /// length of the base first so that two splits of one list differ.
    fn fingerprint(&self) -> u64 {
        let base = u64::try_from(self.base.members().len()).expect("a set fits in u64");
        let hash = fnv1a(FNV_OFFSET, &base.to_le_bytes());
        self.base
            .members()
            .iter()
            .chain(self.replicas.members())
            .fold(hash, |hash, node| fnv1a(hash, &node.0.to_le_bytes()))
    }
}

#[cfg(test)]
mod tests {
    use super::{Heal, HealNumber};
    use crate::journal::ReplicaSet;
    use crate::types::{Fingerprint, NodeId, Weigh};

    fn set(nodes: &[u64]) -> ReplicaSet {
        ReplicaSet::new(nodes.iter().map(|n| NodeId(*n)))
    }

    #[test]
    fn heal_numbers_are_dense_from_one() {
        assert_eq!(HealNumber::FIRST.next(), HealNumber(2));
        assert_eq!(HealNumber::FIRST.previous(), None);
        assert_eq!(HealNumber(3).previous(), Some(HealNumber(2)));
    }

    #[test]
    fn a_heal_fingerprints_its_split() {
        let a = Heal {
            base: set(&[1]),
            replicas: set(&[2, 3]),
        };
        let b = Heal {
            base: set(&[1, 2]),
            replicas: set(&[3]),
        };
        assert_ne!(a.fingerprint(), b.fingerprint());
        assert_eq!(a.fingerprint(), a.clone().fingerprint());
        // Three node ids of eight bytes each.
        assert_eq!(a.weight(), 24);
        assert_eq!(b.weight(), 24);
        let wide = Heal {
            base: set(&[1, 2]),
            replicas: set(&[3, 4, 5]),
        };
        assert_eq!(wide.weight(), 40);
    }
}

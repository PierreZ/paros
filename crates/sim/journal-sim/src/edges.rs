//! The calls that a careful client never makes, and the weights of the
//! calls of a seed.
//!
//! A client of a journal does not respect its contract: it sends the unset
//! leader uuid, an empty write, a write past the end, a read of zero
//! records or from the last position, a truncate past the end. The
//! workload sends such calls on purpose, beside its ordinary ones. Each
//! seed turns on a subset of these edges and draws how often its clients
//! take one ([`Edges::rate`]): swarm testing, so that a seed with many
//! empty writes and no other edge happens as often as a seed with every
//! edge at a low rate. The judges hold each refused input to its exact
//! refusal (`judge::inputs`), and the chain and the fence hold every
//! other one: an edge that the journal takes by mistake breaks the chain
//! or the fence.
//!
//! Each seed also draws a weight for each kind of call that it turns on,
//! so that the mix of calls is not uniform: a seed of mostly reads and a
//! few writes runs other code than a seed of mostly writes.

use moonpool_sim::RandomProvider;

use crate::workload::Kind;

/// An edge of the domain of a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Edge {
    /// A write or a truncate under the unset leader uuid, or a `SetLeader`
    /// to it.
    UnsetLeader,
    /// A write or a truncate under a uuid that never led, or a
    /// `SetLeader` whose `old` never led.
    ForeignLeader,
    /// A write with no block.
    EmptyWrite,
    /// A write past `next_seq`, or at `u64::MAX`.
    PastTheEnd,
    /// A write below `first_seq`, or inside the journal: a position that
    /// another write took.
    TakenPosition,
    /// A write of one record larger than the byte limit.
    HugeRecord,
    /// A read below `first_seq`, past `next_seq`, or at `u64::MAX`.
    OddRead,
    /// A read of zero records, or of `u32::MAX`.
    OddMax,
    /// A truncate below `first_seq`, at or past `next_seq`, or at
    /// `u64::MAX`: the last one lets every record go.
    OddTruncate,
    /// A `SetLeader` whose `new` is the current leader, or whose `old` is
    /// none while a leader is current, or a leader that was replaced. (A
    /// `new` that led before is outside the contract and never drawn.)
    OddSetLeader,
}

impl Edge {
    /// Every edge.
    pub const ALL: [Self; 10] = [
        Self::UnsetLeader,
        Self::ForeignLeader,
        Self::EmptyWrite,
        Self::PastTheEnd,
        Self::TakenPosition,
        Self::HugeRecord,
        Self::OddRead,
        Self::OddMax,
        Self::OddTruncate,
        Self::OddSetLeader,
    ];

    /// How many cases the edge takes in turn: a client takes the edge
    /// first, before its rate, until it took each case once.
    #[must_use]
    pub fn cases(self) -> usize {
        match self {
            Self::EmptyWrite | Self::HugeRecord => 1,
            Self::OddMax => 2,
            Self::UnsetLeader | Self::ForeignLeader | Self::PastTheEnd | Self::OddSetLeader => 3,
            Self::TakenPosition | Self::OddTruncate => 4,
            Self::OddRead => 6,
        }
    }

    /// The kind of call that this edge bends.
    #[must_use]
    pub fn kind(self) -> Kind {
        match self {
            Self::EmptyWrite | Self::PastTheEnd | Self::TakenPosition | Self::HugeRecord => {
                Kind::Write
            }
            Self::OddRead | Self::OddMax => Kind::Read,
            Self::OddTruncate => Kind::Truncate,
            Self::OddSetLeader => Kind::SetLeader,
            // Two kinds each: the draw picks one of the kinds turned on.
            Self::UnsetLeader | Self::ForeignLeader => Kind::Write,
        }
    }
}

/// The edges and the weights of the calls of one seed.
#[derive(Clone, Debug)]
pub struct Edges {
    /// The edges that this seed turns on.
    pub on: Vec<Edge>,
    /// How often a call of a client takes an edge, when one fits its kind.
    pub rate: f64,
    /// The weight of each kind of call that the seed turns on.
    pub weights: Vec<(Kind, u32)>,
}

impl Edges {
    /// Draws the edges and the weights of a seed whose swarm turns on
    /// `kinds`. Each edge is on with odds of three in four, and the rate is
    /// drawn from a few levels, from rare to most calls.
    #[must_use]
    pub fn draw(random: &impl RandomProvider, kinds: &[Kind]) -> Self {
        let on = Edge::ALL
            .into_iter()
            .filter(|_| random.random_bool(0.75))
            .collect();
        let rate = [0.05, 0.15, 0.3, 0.6][random.random_range(0..4usize)];
        let weights = kinds
            .iter()
            .map(|kind| (*kind, random.random_range(1..9u32)))
            .collect();
        Self { on, rate, weights }
    }

    /// The kind of the next call, by the weights of the seed.
    #[must_use]
    pub fn kind(&self, random: &impl RandomProvider) -> Kind {
        let total: u32 = self.weights.iter().map(|(_, weight)| weight).sum();
        let mut pick = random.random_range(0..total);
        for (kind, weight) in &self.weights {
            if pick < *weight {
                return *kind;
            }
            pick -= weight;
        }
        unreachable!("the pick is below the sum of the weights")
    }

    /// An edge for a call of `kind`, or `None` for an ordinary call. An
    /// edge that the client took fewer times than it has cases (`taken`
    /// counts them) comes first, on half of the calls that fit it: a seed
    /// that turns an edge on takes each of its cases early, whatever its
    /// rate.
    #[must_use]
    pub fn edge(
        &self,
        random: &impl RandomProvider,
        kind: Kind,
        taken: &std::collections::BTreeMap<Edge, usize>,
    ) -> Option<Edge> {
        let fit: Vec<Edge> = self
            .on
            .iter()
            .copied()
            .filter(|edge| {
                edge.kind() == kind
                    || (matches!(edge, Edge::UnsetLeader | Edge::ForeignLeader)
                        && matches!(kind, Kind::Truncate | Kind::SetLeader))
            })
            .collect();
        let new: Vec<Edge> = fit
            .iter()
            .copied()
            .filter(|edge| taken.get(edge).copied().unwrap_or(0) < edge.cases())
            .collect();
        if !new.is_empty() && random.random_bool(0.5) {
            return Some(new[random.random_range(0..new.len())]);
        }
        if fit.is_empty() || !random.random_bool(self.rate) {
            return None;
        }
        Some(fit[random.random_range(0..fit.len())])
    }
}

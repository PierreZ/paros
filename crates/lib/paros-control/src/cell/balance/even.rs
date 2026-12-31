//! [`EvenHelpers`], the balancer of the tasks that keep nothing on disk.

use std::time::Duration;

use paros_journal::config::Tunables;

use super::{Balancer, Move, Snapshot};

/// The least gap between two machines for a move. A move makes the gap smaller by 2, so
/// with a gap of 1 it would only swap the two machines, again and again.
const GAP: usize = 2;

/// Evens out the count of batchers, unbatchers, proxy leaders and controllers of journals
/// over the machines of the cell.
///
/// - The machine that answers and has the most helpers gives one. When it has none that
///   can move, the next one gives.
/// - The steady machine with the fewest takes it. When it can run none of them, the next
///   one takes.
/// - The giver has at least 2 helpers more than the taker.
/// - A helper goes to any machine of the cell, also to one that does not carry its
///   journal, but never to one that has a task of the same role of the journal. A journal
///   that is not whole keeps its places.
/// - A tie goes to the lowest id: of the machine, then of the journal, then the role.
///
/// The bounds that follow: each move makes the sum of the squares of the counts smaller,
/// so the moves end. When every journal is whole and every machine is steady, the counts
/// then differ by 1 at most: a machine with more helpers than another one always has one
/// that the other can run. The moves are then the fewest possible, and no task moves two
/// times. While a journal heals, the moves end when no single move that the rules allow makes
/// the cell more even, and a task can move again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EvenHelpers {
    /// A machine gets a helper only when it answers for this long without a break: one
    /// that starts again and again gets none.
    pub steady: Duration,
}

impl Default for EvenHelpers {
    /// With [`Tunables::replica_silence`], the time after which a silent machine loses
    /// its replicas.
    fn default() -> Self {
        Self {
            steady: Tunables::DEFAULT.replica_silence,
        }
    }
}

impl Balancer for EvenHelpers {
    fn next(&self, cell: &Snapshot) -> Option<Move> {
        cell.fullest_first().find_map(|(from, most)| {
            let lighter = cell.emptiest_first();
            let lighter = lighter.take_while(|(_, few)| most >= few + GAP);
            let mut takers = lighter.filter(|(to, _)| cell.steady(*to, self.steady));
            takers.find_map(|(to, _)| {
                let (journal, role) = cell.movable(from, to)?;
                Some(Move::Task {
                    journal,
                    role,
                    from,
                    to,
                })
            })
        })
    }
}

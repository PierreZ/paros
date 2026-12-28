//! The judge of a node that reports its store whole (departure M12).
//!
//! A controller offers only such a node as a spare, and a move then counts
//! the store as a good copy of the journal. The report is the word of the
//! node, so this judge compares it with the records that moonpool's disk
//! surely reads wrong ([`moonpool_sim::RecordDamage::reads_wrong`]): a sector
//! does not read, a fault flipped a byte, or a write that the disk lost or put
//! elsewhere left another value. The records that the engine only counts
//! damaged can hold the right bytes: a misdirected read showed the store other
//! bytes once. So the judge does not see all damage: the bytes that a torn
//! write left are in the engine's count and not in this one.
//!
//! The report says that a scrub read the whole store since the load, and
//! since the node last left its configuration. Rot can strike a record right
//! after the scrub read it, so damage alone does not make the report false.
//! It is false over damage that stood on the disk:
//!
//! - since the open, when no pass of the scrub ended yet;
//! - since before the last pass that ended began;
//! - since a report of the node as a member, when it reports as a spare.
//!
//! It is false too, whatever the disk shows, while the store itself knows
//! of damage ([`Scrubbed::Damage`]): no pass before that answer counts.
//!
//! It is false too while the node misses a slot below the floor that damage
//! took from it with its sealed state: the node does not have its lost base
//! again yet.
//!
//! Only the records that the node still needs count, those at or above its
//! floors. A record that the store wrote again (the node learned it again, or
//! the scrub repaired a copy) and that a fault struck again is new damage: the
//! number of the declaration that wrote the copy tells the two apart.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};

use moonpool_sim::{SimContext, assert_always};
use paros_consensus::journal::JournalId;
use paros_consensus::{Slot, WriteOp};
use paros_journal::ports::Scrubbed;
use paros_journal_moonpool::storage::NodeRecord;

use crate::runner::Recorder;

/// The records of a store that read wrong: the identifier of each one, and the
/// number of the declaration that wrote its copy.
type Damage = BTreeSet<(u64, u64)>;

/// The damage that must be gone before the node may report its store whole.
#[derive(Debug, Default)]
struct Standing {
    /// What stood when the pass under way began.
    pass: Damage,
    /// What stood when the last pass that ended began, and still stood at
    /// its end. `None` before a pass ended since the load.
    unread: Option<Damage>,
    /// What stood at the last report of the node as a member.
    member: Damage,
    /// The store knows of damage since its last pass.
    known: bool,
    /// The last scrub said that the store knows of damage.
    waits: bool,
    /// The node misses slots below the floor that damage took.
    behind: bool,
    /// The floors of the acceptor and of the replica.
    floors: (Slot, Slot),
}

impl Standing {
    /// Whether the node still needs `record`: a record below a floor is
    /// dead, and its store deletes it later.
    fn needs(&self, record: NodeRecord) -> bool {
        match record {
            NodeRecord::Vote(slot) => slot >= self.floors.0,
            NodeRecord::Learned(slot) => slot >= self.floors.1,
            NodeRecord::Sealed | NodeRecord::Interim => true,
        }
    }

    /// Only the damage of `now` still stands.
    fn keep(&mut self, now: &Damage) {
        self.pass.retain(|record| now.contains(record));
        self.member.retain(|record| now.contains(record));
        if let Some(unread) = &mut self.unread {
            unread.retain(|record| now.contains(record));
        }
    }

    /// A pass ended over a disk that shows the damage `now`.
    fn pass_ended(&mut self, now: Damage) {
        self.keep(&now);
        self.unread = Some(std::mem::replace(&mut self.pass, now));
        self.known = false;
        self.waits = false;
    }

    /// The store knows of damage, over a disk that shows the damage `now`:
    /// no earlier pass counts, and the next one that counts begins later.
    fn damage_known(&mut self, now: Damage) {
        self.keep(&now);
        self.unread = None;
        self.pass = now;
        self.known = true;
        self.waits = true;
    }

    /// The store begins a scrub, over a disk that shows the damage `now`. When
    /// the last one knew of damage, the next pass that counts begins at this
    /// one or later, so it reads what struck while the node rested.
    fn scrub_begins(&mut self, now: Damage) {
        if self.waits {
            self.damage_known(now);
        }
    }

    /// Whether some damage stands.
    fn any(&self) -> bool {
        !self.pass.is_empty()
            || !self.member.is_empty()
            || self
                .unread
                .as_ref()
                .is_some_and(|unread| !unread.is_empty())
    }

    /// The damage of `now` that a node which reports a whole store never
    /// read. A `spare` is out of its configuration.
    fn never_read(&mut self, now: &Damage, spare: bool) -> Damage {
        self.keep(now);
        let mut never = self.unread.clone().unwrap_or_else(|| now.clone());
        if spare {
            never.extend(&self.member);
        }
        never
    }
}

/// The judge of the reports of one boot of a node. The wrapper of its store
/// and the wrapper of its network share it.
#[derive(Clone)]
pub struct WholeReports {
    ctx: SimContext,
    shard: String,
    standing: Arc<Mutex<Standing>>,
}

impl WholeReports {
    /// The judge of a node that `recorder` records.
    #[must_use]
    pub fn new(ctx: &SimContext, recorder: &Recorder) -> Self {
        Self {
            ctx: ctx.clone(),
            shard: paros_journal::shard::nodes(JournalId(recorder.journal().0)),
            standing: Arc::default(),
        }
    }

    fn standing(&self) -> std::sync::MutexGuard<'_, Standing> {
        self.standing.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The damaged records of the shard of the nodes on this machine that the
    /// node still needs.
    fn damage(&self, standing: &Standing) -> Damage {
        let damage = self.ctx.storage().record_damage();
        let damage = damage.expect("moonpool reads the disk of a process that runs");
        let records = damage.reads_wrong.into_iter();
        records
            .filter(|((shard, id), _)| *shard == self.shard && standing.needs(NodeRecord::of(*id)))
            .map(|((_, id), declaration)| (id, declaration))
            .collect()
    }

    /// The store opened with these `floors` of the acceptor and of the
    /// replica: its first pass begins.
    pub fn opened(&self, floors: (Slot, Slot)) {
        let mut opened = Standing {
            floors,
            ..Standing::default()
        };
        opened.pass = self.damage(&opened);
        *self.standing() = opened;
    }

    /// The store made `writes` durable, which can raise a floor and write a
    /// damaged record again.
    pub fn persisted(&self, writes: &[WriteOp]) {
        let mut standing = self.standing();
        for write in writes {
            let (votes, learned) = &mut standing.floors;
            match write {
                WriteOp::AcceptorFloor(floor) => *votes = (*votes).max(*floor),
                WriteOp::Truncate { first: floor, .. }
                | WriteOp::TrimmedTo { point: floor, .. } => {
                    *learned = (*learned).max(*floor);
                }
                _ => {}
            }
        }
        self.settle(&mut standing);
    }

    /// The node misses slots below the floor that it lost with its sealed
    /// state, or not any more.
    pub fn is_behind(&self, behind: bool) {
        self.standing().behind = behind;
    }

    /// Forgets the damage that ended.
    fn settle(&self, standing: &mut Standing) {
        if standing.any() {
            let now = self.damage(standing);
            standing.keep(&now);
        }
    }

    /// The store begins a scrub.
    pub fn scrubs(&self) {
        let mut standing = self.standing();
        if standing.waits {
            let now = self.damage(&standing);
            standing.scrub_begins(now);
        }
    }

    /// The store returned from a scrub, which knows `scrubbed`.
    pub fn scrubbed(&self, scrubbed: Scrubbed) {
        let mut standing = self.standing();
        match scrubbed {
            Scrubbed::Part => {
                standing.waits = false;
                self.settle(&mut standing);
            }
            Scrubbed::Pass => {
                let now = self.damage(&standing);
                standing.pass_ended(now);
            }
            Scrubbed::Damage => {
                let now = self.damage(&standing);
                standing.damage_known(now);
            }
        }
    }

    /// The node reports: its store is `whole` or not, and it is a `spare`
    /// or a member.
    pub fn reports(&self, whole: bool, spare: bool) {
        let mut standing = self.standing();
        assert_always!(
            !(whole && standing.known),
            "journal-sim: a node reports whole over known damage",
            { "machine" => self.ctx.my_ip(), "spare" => spare }
        );
        assert_always!(
            !(whole && standing.behind),
            "journal-sim: a node reports whole below the floor it lost",
            { "machine" => self.ctx.my_ip(), "spare" => spare }
        );
        if whole && (standing.any() || standing.unread.is_none()) {
            let now = self.damage(&standing);
            let never: Vec<NodeRecord> = standing
                .never_read(&now, spare)
                .into_iter()
                .map(|(id, _)| NodeRecord::of(id))
                .collect();
            assert_always!(
                never.is_empty(),
                "journal-sim: a node reports whole over damage it never read",
                { "machine" => self.ctx.my_ip(), "spare" => spare, "records" => format!("{never:?}") }
            );
        }
        if !spare {
            standing.member = self.damage(&standing);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Damage, Standing};

    /// Damage of the records `ids`, each written once.
    fn damage<const N: usize>(ids: [u64; N]) -> Damage {
        ids.into_iter().map(|id| (id, id)).collect()
    }

    /// Damage that stood at the open is read by the first pass. Before that
    /// pass ends, a report is false over any damage.
    #[test]
    fn a_report_before_a_pass_ended_covers_no_damage() {
        let mut standing = Standing {
            pass: damage([1]),
            ..Standing::default()
        };
        assert_eq!(standing.never_read(&damage([1, 2]), true), damage([1, 2]));
        assert_eq!(standing.never_read(&damage([]), true), damage([]));
    }

    /// A pass can miss only the damage that struck after it began.
    #[test]
    fn a_pass_reads_the_damage_that_stood_when_it_began() {
        let mut standing = Standing {
            pass: damage([1]),
            ..Standing::default()
        };
        standing.pass_ended(damage([1, 2]));
        assert_eq!(standing.never_read(&damage([1, 2]), true), damage([1]));
        // The next pass owes the damage that struck during the first one.
        standing.pass_ended(damage([1, 2]));
        assert_eq!(standing.never_read(&damage([1, 2]), true), damage([1, 2]));
    }

    /// Once the store knows of damage, a report counts on a new pass only.
    #[test]
    fn known_damage_takes_the_last_pass_back() {
        let mut standing = Standing::default();
        standing.pass_ended(damage([1]));
        assert_eq!(standing.never_read(&damage([1]), true), damage([]));
        standing.damage_known(damage([1]));
        assert!(standing.known);
        assert_eq!(standing.never_read(&damage([1, 2]), true), damage([1, 2]));
        // The next pass began after it, so it read record 1.
        standing.pass_ended(damage([1, 2]));
        assert!(!standing.known);
        assert_eq!(standing.never_read(&damage([1, 2]), true), damage([1]));
    }

    /// Damage that strikes between two scrubs, while the store knows of other
    /// damage, is owed by the next pass that counts. Once a scrub knows of no
    /// damage, a pass can be under way, and it can miss what strikes.
    #[test]
    fn a_pass_owes_what_struck_while_the_node_rested() {
        for (waits, owed) in [(true, damage([2])), (false, damage([]))] {
            let mut standing = Standing::default();
            standing.damage_known(damage([1]));
            standing.waits = waits;
            standing.scrub_begins(damage([1, 2]));
            standing.pass_ended(damage([2]));
            assert_eq!(standing.never_read(&damage([2]), true), owed);
        }
    }

    /// Damage that ended and struck again is new.
    #[test]
    fn a_healed_record_is_owed_no_more() {
        let mut standing = Standing {
            pass: damage([1]),
            ..Standing::default()
        };
        standing.keep(&damage([]));
        standing.pass_ended(damage([1]));
        assert_eq!(standing.never_read(&damage([1]), true), damage([]));
        // The store wrote record 1 again and a fault struck the new copy.
        let struck_again = Damage::from([(1, 7)]);
        assert_eq!(standing.never_read(&struck_again, true), damage([]));
    }

    /// The pass that was under way when a node left its configuration can
    /// miss damage that struck the member: a spare owes that too.
    #[test]
    fn a_spare_owes_the_damage_of_the_member() {
        let mut standing = Standing {
            unread: Some(damage([])),
            member: damage([1]),
            ..Standing::default()
        };
        assert_eq!(standing.never_read(&damage([1]), false), damage([]));
        assert_eq!(standing.never_read(&damage([1]), true), damage([1]));
    }
}

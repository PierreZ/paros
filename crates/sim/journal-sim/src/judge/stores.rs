//! The judge of the stores: what a store reads back at a boot is what its
//! writes left there.
//!
//! It keeps, for each node and each matchmaker, what its store must hold:
//! every batch that the store returned for ([`Event::Persisted`]). The last
//! batch can still be in doubt at a boot: a crash or a failed disk came
//! after the store took it ([`Event::Persists`]) and before it returned. A
//! boot ([`Event::StoreRead`]) then reads one of these images, and nothing
//! else:
//!
//! - the durable batches and the batch in doubt, whole;
//! - the durable batches only;
//! - for a node: the durable batches and the records of the batch in doubt
//!   (the votes, the learned records, the trimmed state), with the scalars
//!   of the batch before.
//!
//! The records prove a part of the scalars, and a boot raises the scalars
//! to it. A vote is a promise of its ballot, and the trimmed state holds the
//! promise and the acceptor floor of its batch and proves that each slot
//! below its floor is chosen. Every scalar must read as exactly this: a
//! fence, a won ballot, a floor or a chosen index that is lower, higher or
//! gone is red.
//!
//! A record can be missing only when the boot reports it damaged
//! (`under_test::agreement` then checks that the fault engine sees that
//! damage). The store still owes the record: each later boot reads it
//! damaged or whole, until the node writes the slot again. A node whose
//! trimmed state is damaged boots with no floor and no chosen index, and
//! learns them again. Its store deletes the learned records below the floor
//! some time after the trim, so such a boot can still read some of them,
//! each one as it was.
//!
//! What a boot read is durable from then on, also the batch that was in
//! doubt: the task acts on it. A damaged record shows no value, so two
//! images can explain one boot. The judge then goes on with both, and turns
//! red when none is left.

use std::collections::BTreeMap;
use std::fmt::Debug;

use crate::event::store::{
    MatchmakerImage, MatchmakerScalars, MatchmakerWrite, NodeImage, NodeWrite,
};
use crate::event::{AcceptorId, Ballot, Event, MatchmakerRef, Stamped, VoteRecord};
use crate::judge::{Judge, Verdict, red};

/// The records of a node by slot: a ballot and a value.
type Records = BTreeMap<u64, (Ballot, u64)>;

/// The scalars of a node.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Scalars {
    promise: Ballot,
    acceptor_floor: u64,
    chosen: Option<u64>,
    fence: Ballot,
    won: Ballot,
    retire: bool,
    config: Option<u64>,
}

/// The state of a trimmed log, with the promise and the floors of the batch
/// that wrote it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Trimmed {
    promise: Ballot,
    acceptor_floor: u64,
    floor: u64,
    state: Option<u64>,
}

/// What the store of a node holds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Node {
    scalars: Scalars,
    votes: Records,
    learned: Records,
    trimmed: Option<Trimmed>,
    /// The floor of the replica in force. It is the floor of `trimmed`,
    /// and zero after a boot that read `trimmed` damaged.
    floor: u64,
    /// The learned records below a floor: the store deletes each one at any
    /// time after the trim that dropped it.
    dropped: Records,
}

impl Node {
    /// Raises the floor of the replica to `floor`.
    fn drop_learned(&mut self, floor: u64) {
        let kept = self.learned.split_off(&floor);
        self.dropped
            .extend(std::mem::replace(&mut self.learned, kept));
        self.floor = floor;
    }

    /// This store after the batch `writes`.
    fn after(&self, writes: &[NodeWrite]) -> Self {
        let mut next = self.clone();
        let mut trimmed = None;
        // A learned record that the batch itself trims is never written: the
        // record of its slot from before stays until the store deletes it.
        let kept = writes.iter().filter_map(|write| match write {
            NodeWrite::Trim { floor, .. } => Some(*floor),
            _ => None,
        });
        let kept = kept.max().unwrap_or_default();
        for write in writes {
            match *write {
                NodeWrite::Promise(ballot) => next.scalars.promise = ballot,
                NodeWrite::Vote(vote) => {
                    next.votes.insert(vote.slot, (vote.ballot, vote.value));
                }
                NodeWrite::Learned(record) => {
                    if record.slot >= kept {
                        next.learned
                            .insert(record.slot, (record.ballot, record.value));
                    }
                }
                NodeWrite::AcceptorFloor(floor) => {
                    let floor = floor.max(next.scalars.acceptor_floor);
                    next.scalars.acceptor_floor = floor;
                    next.votes = next.votes.split_off(&floor);
                }
                NodeWrite::ChosenIndex(slot) => next.scalars.chosen = Some(slot),
                NodeWrite::Trim { floor, state, jump } => {
                    if jump {
                        next.scalars.chosen = next.scalars.chosen.max(floor.checked_sub(1));
                    }
                    next.drop_learned(next.floor.max(floor));
                    trimmed = Some(state);
                }
                NodeWrite::Fence(ballot) => next.scalars.fence = ballot,
                NodeWrite::Won(ballot) => next.scalars.won = ballot,
                NodeWrite::Retire(checked) => next.scalars.retire = checked,
                NodeWrite::Config(config) => next.scalars.config = Some(config),
            }
        }
        // The state is written with the scalars that the whole batch leaves.
        if let Some(state) = trimmed {
            next.trimmed = Some(Trimmed {
                promise: next.scalars.promise,
                acceptor_floor: next.scalars.acceptor_floor,
                floor: next.floor,
                state,
            });
        }
        next
    }

    /// This store with the records that the batch leading to `whole` wrote,
    /// and none of its scalars: a floor that only the scalars hold did not
    /// move, so the records below it are still there.
    fn with_records_of(&self, whole: &Self) -> Self {
        let mut store = self.clone();
        store.votes.extend(&whole.votes);
        store.learned.extend(&whole.learned);
        store.trimmed = whole.trimmed;
        store
    }

    /// The state of the node that read `image` from this store, or what
    /// `image` lacks or has too much.
    fn read(&self, image: &NodeImage) -> Result<Self, String> {
        let mut node = self.clone();
        node.read_trimmed(image)?;
        node.raise_promise();
        node.scalars.same(image)?;

        let read = by_slot(&image.votes);
        let damaged: BTreeMap<u64, Option<Ballot>> = image
            .damaged_votes
            .iter()
            .map(|record| (record.slot, Some(record.ballot)))
            .collect();
        records("vote", &node.votes, &read, &damaged, &Records::new())?;

        let read = by_slot(&image.learned);
        let damaged = image
            .damaged_learned
            .iter()
            .map(|slot| (*slot, None))
            .collect();
        records(
            "learned record",
            &node.learned,
            &read,
            &damaged,
            &node.dropped,
        )?;
        // The node goes on with each record that it read or that it reports
        // damaged, also below the floor of a trimmed state that is damaged.
        for slot in damaged.keys() {
            if let Some(record) = node.dropped.get(slot) {
                node.learned.entry(*slot).or_insert(*record);
            }
        }
        node.learned.extend(read);
        Ok(node)
    }

    /// Reads the trimmed state of `image`, and raises the scalars to what
    /// it proves.
    fn read_trimmed(&mut self, image: &NodeImage) -> Result<(), String> {
        let held = self.trimmed;
        let mut floor = 0;
        if image.state_damaged {
            if held.is_none() {
                return Err("the trimmed state reads damaged, and the store held none".to_string());
            }
            self.scalars.chosen = None;
        } else {
            if image.state != held.and_then(|trimmed| trimmed.state) {
                return Err(format!(
                    "the trimmed state reads {:x?}, and the store held {held:x?}",
                    image.state
                ));
            }
            if let Some(trimmed) = held {
                floor = trimmed.floor;
                let scalars = &mut self.scalars;
                scalars.acceptor_floor = scalars.acceptor_floor.max(trimmed.acceptor_floor);
                scalars.chosen = scalars.chosen.max(trimmed.floor.checked_sub(1));
                self.votes = self.votes.split_off(&scalars.acceptor_floor);
            }
        }
        self.drop_learned(floor);
        if image.floor != floor {
            return Err(format!(
                "the floor of the replica reads {}, and the store held {floor}",
                image.floor
            ));
        }
        Ok(())
    }

    /// Raises the promise to what the votes and the trimmed state prove, the
    /// damaged ones too: a damaged record keeps its ballot.
    fn raise_promise(&mut self) {
        let votes = self.votes.values().map(|(ballot, _)| *ballot);
        let trimmed = self.trimmed.map(|trimmed| trimmed.promise);
        self.scalars.promise = votes.chain(trimmed).fold(self.scalars.promise, Ord::max);
    }
}

impl Scalars {
    /// Compares the scalars of `image` with these.
    fn same(&self, image: &NodeImage) -> Result<(), String> {
        /// `None` when `read` is `held`.
        fn differs<T: PartialEq + Debug>(what: &str, read: &T, held: &T) -> Option<String> {
            (read != held).then(|| format!("{what} reads {read:x?}, and the store held {held:x?}"))
        }
        let first = [
            differs("the promise", &image.promise, &self.promise),
            differs(
                "the acceptor floor",
                &image.acceptor_floor,
                &self.acceptor_floor,
            ),
            differs("the chosen index", &image.chosen, &self.chosen),
            differs("the registration fence", &image.fence, &self.fence),
            differs("the won ballot", &image.won, &self.won),
            differs("the retire mark", &image.retire, &self.retire),
            differs("the stored configuration", &image.config, &self.config),
        ];
        first.into_iter().flatten().next().map_or(Ok(()), Err)
    }
}

/// `records` by slot.
fn by_slot(records: &[VoteRecord]) -> Records {
    records
        .iter()
        .map(|record| (record.slot, (record.ballot, record.value)))
        .collect()
}

/// Compares the records `read` at a boot with those that the store `held`:
/// each one is there with its ballot and value, or `damaged` (with its
/// ballot, when the boot reports it), and no other one is there. A record of
/// `dropped` can be there too, as it was.
fn records(
    what: &str,
    held: &Records,
    read: &Records,
    damaged: &BTreeMap<u64, Option<Ballot>>,
    dropped: &Records,
) -> Result<(), String> {
    let is = |ballot: Ballot, reported: &Option<Ballot>| reported.is_none_or(|at| at == ballot);
    for (slot, record) in held {
        let lost = damaged.get(slot).is_some_and(|at| is(record.0, at));
        if read.get(slot) != Some(record) && !lost {
            return Err(format!(
                "the {what} at slot {slot} reads {:x?}, the store held {record:x?}, and the boot \
                 reports no damage",
                read.get(slot)
            ));
        }
    }
    for (slot, record) in read {
        if held.get(slot).or_else(|| dropped.get(slot)) != Some(record) {
            return Err(format!(
                "the {what} at slot {slot} reads {record:x?}, and the store held {:x?}",
                dropped.get(slot)
            ));
        }
    }
    for (slot, at) in damaged {
        let kept = held.get(slot).or_else(|| dropped.get(slot));
        if !kept.is_some_and(|(ballot, _)| is(*ballot, at)) {
            return Err(format!(
                "the {what} at slot {slot} reads damaged ({at:x?}), and the store held {kept:x?}"
            ));
        }
    }
    Ok(())
}

/// `image` after the batch `writes`.
fn matchmaker_after(image: &MatchmakerImage, writes: &[MatchmakerWrite]) -> MatchmakerImage {
    let mut next = image.clone();
    for write in writes {
        match write {
            MatchmakerWrite::Register(ballot, record) => {
                next.registrations.insert(*ballot, *record);
            }
            MatchmakerWrite::Watermark(watermark) => {
                next.scalars.watermark = next.scalars.watermark.max(*watermark);
            }
            MatchmakerWrite::Scalars(scalars) => {
                next.scalars = MatchmakerScalars {
                    watermark: next.scalars.watermark.max(scalars.watermark),
                    ..*scalars
                };
            }
            MatchmakerWrite::Install {
                scalars,
                registrations,
            } => {
                next.scalars = *scalars;
                next.registrations.clone_from(registrations);
            }
        }
        let watermark = next.scalars.watermark;
        next.registrations = next.registrations.split_off(&watermark);
    }
    next
}

/// The store of a node that ran.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Ran {
    /// What the store holds.
    disk: Node,
    /// What the node holds since its boot, with the scalars that the boot
    /// raised. Its next batch writes them, and a scrub can write them at any
    /// time before.
    live: Node,
}

/// What a node store can hold, and the batch in doubt.
#[derive(Debug)]
struct NodeStore {
    /// Each state that explains every boot until now.
    durable: Vec<Ran>,
    doubt: Option<Vec<NodeWrite>>,
    /// The identity mark that its first boot read.
    identity: Option<u64>,
}

impl Default for NodeStore {
    fn default() -> Self {
        Self {
            durable: vec![Ran::default()],
            doubt: None,
            identity: None,
        }
    }
}

impl NodeStore {
    /// Each image that a boot can read, with its name.
    fn images(&mut self) -> Vec<(&'static str, Node)> {
        let doubt = self.doubt.take();
        let mut images = Vec::new();
        for Ran { disk, live } in &self.durable {
            if let Some(writes) = &doubt {
                let whole = live.after(writes);
                for base in [disk, live] {
                    images.push((
                        "with the records of the batch in doubt",
                        base.with_records_of(&whole),
                    ));
                }
                images.push(("with the batch in doubt", whole));
            }
            images.push(("with the durable batches", disk.clone()));
            images.push(("with the durable batches", live.clone()));
        }
        let mut distinct: Vec<(&'static str, Node)> = Vec::new();
        for (which, image) in images {
            if distinct.iter().all(|(_, other)| *other != image) {
                distinct.push((which, image));
            }
        }
        distinct
    }

    /// The batch in doubt is durable.
    fn persisted(&mut self) {
        let Some(writes) = self.doubt.take() else {
            return;
        };
        for ran in &mut self.durable {
            let next = ran.live.after(&writes);
            // The store writes its scalars with each record, and with a
            // floor of the acceptor that the boot raised. A batch with none
            // of these that changes nothing writes nothing, or restates the
            // scalars that its load concluded.
            let records = writes.iter().any(|write| {
                matches!(
                    write,
                    NodeWrite::Vote(_) | NodeWrite::Learned(_) | NodeWrite::Trim { .. }
                )
            });
            let raised = next.scalars.acceptor_floor > ran.disk.scalars.acceptor_floor;
            if records || raised || next != ran.live {
                ran.disk.clone_from(&next);
                ran.live = next;
            }
        }
    }

    /// The node boots and reads `image`.
    fn read(&mut self, image: &NodeImage) -> Result<(), String> {
        let identity = *self.identity.get_or_insert(image.identity);
        if image.identity != identity {
            return Err(format!(
                "the identity mark reads {:x}, and the store held {identity:x}",
                image.identity
            ));
        }
        let mut explain = Vec::new();
        let mut lacks = Vec::new();
        for (which, mut disk) in self.images() {
            match disk.read(image) {
                Ok(live) => {
                    // The next write of the store deletes the learned records
                    // below the floor that the node read, and a crash can
                    // keep that and lose the scalars that came with it.
                    let kept = disk.learned.split_off(&live.floor);
                    disk.dropped
                        .extend(std::mem::replace(&mut disk.learned, kept));
                    let ran = Ran { disk, live };
                    if !explain.contains(&ran) {
                        explain.push(ran);
                    }
                }
                Err(why) => lacks.push(format!("{which}: {why}")),
            }
        }
        if explain.is_empty() {
            return Err(lacks.join("; "));
        }
        self.durable = explain;
        Ok(())
    }
}

/// What the store of a matchmaker holds, and the batch in doubt.
#[derive(Debug, Default)]
struct MatchmakerStore {
    /// `None` before the first boot: the format of the store wrote its first
    /// scalars, and no event shows them.
    durable: Option<MatchmakerImage>,
    doubt: Option<Vec<MatchmakerWrite>>,
}

/// Turns red when a store reads back at a boot something else than what its
/// writes left there.
#[derive(Debug, Default)]
pub struct Stores {
    nodes: BTreeMap<AcceptorId, NodeStore>,
    matchmakers: BTreeMap<MatchmakerRef, MatchmakerStore>,
    verdict: Option<Verdict>,
}

impl Stores {
    /// A node booted and read `image`.
    fn node_read(&mut self, at: u64, acceptor: AcceptorId, image: &NodeImage) -> Option<Verdict> {
        let why = self.nodes.entry(acceptor).or_default().read(image).err()?;
        Some(red(
            at,
            format!(
                "the store of acceptor {} took back what it made durable ({why})",
                acceptor.0
            ),
        ))
    }

    /// A matchmaker booted and read `image`.
    fn matchmaker_read(
        &mut self,
        at: u64,
        matchmaker: MatchmakerRef,
        image: &MatchmakerImage,
        formatted: bool,
    ) -> Option<Verdict> {
        let store = self.matchmakers.entry(matchmaker).or_default();
        let doubt = store.doubt.take();
        let Some(durable) = &store.durable else {
            store.durable = Some(image.clone());
            let blank = formatted && image.registrations.is_empty();
            return (!blank).then(|| {
                red(
                    at,
                    format!(
                        "matchmaker {} reads {image:x?} from a store that was only formatted",
                        matchmaker.0
                    ),
                )
            });
        };
        let whole = doubt.map(|writes| matchmaker_after(durable, &writes));
        if image == durable || whole.as_ref() == Some(image) {
            store.durable = Some(image.clone());
            return None;
        }
        Some(red(
            at,
            format!(
                "the store of matchmaker {} took back what it made durable: it reads {image:x?}, \
                 and it held {durable:x?}, or {whole:x?} with the batch in doubt",
                matchmaker.0
            ),
        ))
    }

    fn judge(&mut self, event: &Stamped) -> Option<Verdict> {
        match &event.event {
            Event::Persists { acceptor, writes } => {
                self.nodes.entry(*acceptor).or_default().doubt = Some(writes.clone());
            }
            Event::Persisted { acceptor } => {
                self.nodes.entry(*acceptor).or_default().persisted();
            }
            Event::StoreRead { acceptor, image } => {
                return self.node_read(event.seq, *acceptor, image);
            }
            // The store lost everything. The judge of votes holds the
            // acceptor to never run again under its id.
            Event::Wiped { acceptor } | Event::Damaged { acceptor } => {
                self.nodes.remove(acceptor);
            }
            Event::MatchmakerPersists { matchmaker, writes } => {
                self.matchmakers.entry(*matchmaker).or_default().doubt = Some(writes.clone());
            }
            Event::MatchmakerPersisted { matchmaker } => {
                let store = self.matchmakers.entry(*matchmaker).or_default();
                if let Some(writes) = store.doubt.take()
                    && let Some(durable) = &store.durable
                {
                    store.durable = Some(matchmaker_after(durable, &writes));
                }
            }
            Event::MatchmakerStoreRead {
                matchmaker,
                image,
                formatted,
            } => {
                return self.matchmaker_read(event.seq, *matchmaker, image, *formatted);
            }
            _ => {}
        }
        None
    }
}

impl Judge for Stores {
    fn name(&self) -> &'static str {
        "stores"
    }

    fn observe(&mut self, event: &Stamped) -> Verdict {
        if self.verdict.is_none() {
            self.verdict = self.judge(event);
        }
        self.verdict.clone().unwrap_or(Verdict::Green)
    }

    fn finish(&mut self) -> Verdict {
        self.verdict.clone().unwrap_or(Verdict::Green)
    }
}

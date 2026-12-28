//! The writes and the boot images of the stores, translated from the types
//! of paros-consensus into the types of the event stream
//! ([`crate::event::store`]).

use std::collections::BTreeMap;
use std::fmt::Debug;

use paros_consensus::contract::AcceptorWrite;
use paros_consensus::journal::state::JournalState;
use paros_consensus::journal::{Command, command_fingerprint};
use paros_consensus::matchmaker::{
    MatchmakerHardState, MatchmakerWriteOp, Registration, RegistryStorage,
};
use paros_consensus::{Ballot, Slot, Storage as _, WriteOp};
use paros_journal::ports::Records;
use paros_journal_moonpool::storage;

use super::recorded::ballot;
use crate::event::store::{
    MatchmakerImage, MatchmakerScalars, MatchmakerWrite, NodeImage, NodeWrite,
};
use crate::event::{self, DamagedRecord, VoteRecord};

/// The fingerprint of `text` (FNV-1a).
fn fingerprint_of(text: &str) -> u64 {
    text.bytes().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// The fingerprint of `value`: every field, as its debug text shows it.
fn fingerprint(value: &impl Debug) -> u64 {
    fingerprint_of(&format!("{value:?}"))
}

/// The record of `command` at `slot` and ballot `at`.
fn record(slot: Slot, at: Ballot, command: &Command) -> VoteRecord {
    VoteRecord {
        slot: slot.0,
        ballot: ballot(at),
        value: command_fingerprint(command),
    }
}

/// The fingerprint of the state that a trimmed log folds to, `None` for the
/// state of a new journal: a store that trimmed nothing reads it too.
fn state(folded: &JournalState) -> Option<u64> {
    (*folded != JournalState::default()).then(|| fingerprint(folded))
}

/// One write of a node, `None` for a marker that changes nothing in the
/// store.
pub(super) fn node_write(write: &WriteOp) -> Option<NodeWrite> {
    Some(match write {
        WriteOp::Acceptor(AcceptorWrite::SetPromise(promise)) => {
            NodeWrite::Promise(ballot(*promise))
        }
        WriteOp::Acceptor(AcceptorWrite::AppendAccepted {
            slot,
            ballot,
            value,
        }) => NodeWrite::Vote(record(*slot, *ballot, value)),
        WriteOp::Learned {
            slot,
            ballot,
            command,
        } => NodeWrite::Learned(record(*slot, *ballot, command)),
        WriteOp::AcceptorFloor(floor) => NodeWrite::AcceptorFloor(floor.0),
        WriteOp::SetChosenIndex(slot) => NodeWrite::ChosenIndex(slot.0),
        WriteOp::Report(_) => return None,
        WriteOp::Truncate { first, sealed } => NodeWrite::Trim {
            floor: first.0,
            state: state(sealed),
            jump: false,
        },
        WriteOp::TrimmedTo {
            point,
            state: folded,
        } => NodeWrite::Trim {
            floor: point.0,
            state: state(folded),
            jump: true,
        },
        WriteOp::RegistrationFence(fence) => NodeWrite::Fence(ballot(*fence)),
        WriteOp::Phase2Opened(won) => NodeWrite::Won(ballot(*won)),
        WriteOp::RetireMark(mark) => NodeWrite::Retire(mark.checked),
        WriteOp::StoredConfig(stored) => NodeWrite::Config(fingerprint(stored)),
    })
}

/// The records that `read` gives for the slots from `first` to `last`.
fn records(
    first: Slot,
    last: Option<Slot>,
    read: impl Fn(Slot) -> Option<(Ballot, Command)>,
) -> Vec<VoteRecord> {
    let slots = last.map(|last| first.0..=last.0).into_iter().flatten();
    slots
        .map(Slot)
        .filter_map(|slot| read(slot).map(|(at, command)| record(slot, at, &command)))
        .collect()
}

/// Whether the store of `image` holds a readable learned record at `slot`: in
/// the image, or only on the disk
/// (`paros_consensus::Storage::learned_window`).
pub(super) fn holds(image: &impl paros_consensus::Storage, slot: Slot) -> bool {
    let old = image.learned_first()..image.learned_window();
    let on_disk = old.contains(&slot) && !image.learned_faulty().contains(&slot);
    on_disk || image.learned(slot).is_some()
}

/// The slots whose record `image` left on the disk, in order.
pub(super) fn left_on_disk(image: &impl paros_consensus::Storage) -> Vec<Slot> {
    let old = image.learned_first().0..image.learned_window().0;
    let faulty = image.learned_faulty();
    old.map(Slot)
        .filter(|slot| !faulty.contains(slot))
        .collect()
}

/// What a node read back at a boot: `image`, and the `old` records that it
/// left on the disk.
pub(super) fn node_image(image: &storage::NodeImage, old: &Records) -> NodeImage {
    let (hard_state, identity) = image.initial_state();
    NodeImage {
        identity: fingerprint(&identity),
        owner: identity.has_matchmakers().then_some(identity.id.0),
        promise: ballot(hard_state.max_promised_ballot),
        acceptor_floor: image.first_slot().0,
        votes: records(image.first_slot(), image.last_slot(), |slot| {
            image.accepted(slot)
        }),
        // A damaged record keeps its slot and ballot, and lost its value.
        damaged_votes: image
            .faulty_entries()
            .into_iter()
            .map(|(slot, at)| DamagedRecord {
                slot: slot.0,
                ballot: ballot(at),
            })
            .collect(),
        floor: image.learned_first().0,
        state: state(&image.sealed_state()),
        state_damaged: image.sealed_damaged(),
        lost: image.lost_floor().map(|slot| slot.0),
        learned: records(image.learned_first(), image.learned_last(), |slot| {
            image.learned(slot).or_else(|| old.get(&slot).cloned())
        }),
        damaged_learned: image.learned_faulty().iter().map(|slot| slot.0).collect(),
        chosen: hard_state.chosen_index.map(|slot| slot.0),
        fence: ballot(image.registration_fence()),
        won: ballot(image.phase2_opened()),
        retire: image.retire_mark().checked,
        config: image.stored_config().as_ref().map(fingerprint),
    }
}

/// The scalars of a matchmaker.
fn scalars(scalars: &MatchmakerHardState) -> MatchmakerScalars {
    let mut rest = format!("{scalars:?}");
    // The watermark changes alone too, so it is apart from the fingerprint
    // of the rest. The scalars of the journal come last in the text, after
    // the bootstraps, which hold watermarks of their own.
    let watermark = format!("{:?}", scalars.gc_watermark());
    let at = rest
        .rfind(&watermark)
        .expect("the scalars of a matchmaker show their watermark");
    rest.replace_range(at..at + watermark.len(), "");
    MatchmakerScalars {
        generation: scalars.generation.0,
        watermark: ballot(scalars.gc_watermark()),
        rest: fingerprint_of(&rest),
    }
}

/// The registrations of a matchmaker.
fn registrations<'a>(
    held: impl IntoIterator<Item = (&'a Ballot, &'a Registration)>,
) -> BTreeMap<event::Ballot, u64> {
    held.into_iter()
        .map(|(at, registration)| (ballot(*at), fingerprint(registration)))
        .collect()
}

/// One write of a matchmaker.
pub(super) fn matchmaker_write(write: &MatchmakerWriteOp) -> MatchmakerWrite {
    match write {
        MatchmakerWriteOp::Register {
            ballot: at,
            registration,
        } => MatchmakerWrite::Register(ballot(*at), fingerprint(registration)),
        MatchmakerWriteOp::SetGcWatermark { watermark } => {
            MatchmakerWrite::Watermark(ballot(*watermark))
        }
        MatchmakerWriteOp::SetScalars(state) => MatchmakerWrite::Scalars(scalars(state)),
        MatchmakerWriteOp::InstallRegistry {
            scalars: state,
            registrations: held,
        } => MatchmakerWrite::Install {
            scalars: scalars(state),
            registrations: registrations(held),
        },
    }
}

/// Whether `scalars` are the ones of a store that the program formatted, and
/// that its matchmaker never wrote.
pub(super) fn is_formatted(scalars: &MatchmakerHardState) -> bool {
    *scalars == MatchmakerHardState::formatted()
}

/// What a matchmaker read back at a boot.
pub(super) fn matchmaker_image(image: &impl RegistryStorage) -> MatchmakerImage {
    let held = image.registrations();
    MatchmakerImage {
        scalars: scalars(&image.initial_state()),
        registrations: registrations(held.iter().map(|(at, registration)| (at, registration))),
    }
}

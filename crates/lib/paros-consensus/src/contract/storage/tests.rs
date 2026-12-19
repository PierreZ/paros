//! The defaults of [`Storage`]: a store of a plain deployment implements ten
//! methods, and a store of a deployment with matchmakers that forgot one of
//! the other three stops the boot.

use super::Storage;
use crate::contract::config::Config;
use crate::contract::hard_state::HardState;
use crate::contract::limits::Limits;
use crate::contract::write::RetireMark;
use crate::journal::state::JournalState;
use crate::journal::{Command, JournalId};
use crate::membership::MatchmakerId;
use crate::node::ColocatedNode;
use crate::types::{Ballot, NodeId, Slot};

/// An empty store that implements only the required methods.
struct TenMethods {
    config: Config,
}

impl TenMethods {
    fn plain() -> Self {
        let ids = [NodeId(1), NodeId(2), NodeId(3)];
        Self {
            config: Config::new(ids[0], JournalId::UNSET).with_peers(ids),
        }
    }

    fn with_matchmakers() -> Self {
        let mut store = Self::plain();
        store.config.matchmakers = vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)];
        store
    }
}

impl Storage for TenMethods {
    fn initial_state(&self) -> (HardState, Config) {
        (HardState::default(), self.config.clone())
    }
    fn accepted(&self, _: Slot) -> Option<(Ballot, Command)> {
        None
    }
    fn first_slot(&self) -> Slot {
        Slot(0)
    }
    fn last_slot(&self) -> Option<Slot> {
        None
    }
    fn sealed_state(&self) -> JournalState {
        JournalState::default()
    }
    fn faulty_entries(&self) -> Vec<(Slot, Ballot)> {
        Vec::new()
    }
    fn learned(&self, _: Slot) -> Option<(Ballot, Command)> {
        None
    }
    fn learned_first(&self) -> Slot {
        Slot(0)
    }
    fn learned_last(&self) -> Option<Slot> {
        None
    }
    fn learned_faulty(&self) -> Vec<Slot> {
        Vec::new()
    }
}

#[test]
fn a_plain_store_boots_on_the_defaults() {
    let store = TenMethods::plain();
    assert_eq!(store.registration_fence(), Ballot::zero());
    assert_eq!(store.retire_mark(), RetireMark::default());
    assert!(!store.voted());
    assert_eq!(store.stored_config(), None);
    assert_eq!(store.phase2_opened(), Ballot::zero());
    let node = ColocatedNode::new(&store, Limits::DEFAULT);
    assert_eq!(node.stored_config(), None);
    assert_eq!(node.registration_fence(), Ballot::zero());
    assert_eq!(node.retire_mark(), RetireMark::default());
    assert!(!node.voted());
}

#[test]
#[should_panic(expected = "implements Storage::registration_fence")]
fn a_matchmaker_store_without_its_fence_stops_the_boot() {
    let _ = ColocatedNode::new(&TenMethods::with_matchmakers(), Limits::DEFAULT);
}

#[test]
#[should_panic(expected = "implements Storage::retire_mark")]
fn a_matchmaker_store_without_its_retire_mark_is_refused() {
    let _ = TenMethods::with_matchmakers().retire_mark();
}

#[test]
#[should_panic(expected = "implements Storage::voted")]
fn a_matchmaker_store_without_its_vote_mark_is_refused() {
    let _ = TenMethods::with_matchmakers().voted();
}

#[test]
#[should_panic(expected = "implements Storage::stored_config")]
fn a_matchmaker_store_without_its_stored_configuration_is_refused() {
    let _ = TenMethods::with_matchmakers().stored_config();
}

#[test]
#[should_panic(expected = "implements Storage::phase2_opened")]
fn a_matchmaker_store_without_its_won_ballot_is_refused() {
    let _ = TenMethods::with_matchmakers().phase2_opened();
}

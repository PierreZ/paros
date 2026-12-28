//! What a machine declares to a simulation about its stores
//! (`paros_journal::shard`): which ones an earlier life of it lost, and which
//! ones it has now. A machine that lost its disk has the same address and
//! runs new tasks there, so the simulation must not take a new store for a
//! copy of the lost one.
//!
//! Nothing here does anything outside a simulation (`shard::is_active`).

use paros_control::cell::{Description, Task};
use paros_journal::config::Role;
use paros_journal::shard;
use paros_journal_moonpool::address::host;

/// `task` of `journal` never runs again: its store is lost, or its machine lost
/// its disk and has another id, or another machine has its place, under another id. The
/// machine is `here`, by the name of its host.
pub(crate) fn lost(task: Task, journal: &Description, here: &str) {
    if !moonpool_buggify::shard::is_active() {
        return;
    }
    let config = journal.config_of(task.role).expect("a task of its journal");
    match task.role {
        Role::Node(id) => shard::lose_node(&config, id, host),
        Role::Matchmaker(id) => shard::lose_matchmaker(&config, id),
        Role::Controller(id) => shard::lose_controller(&config, id),
        Role::Replica(index) => shard::lose_replica(&config, index, here),
        Role::Batcher(_) | Role::Unbatcher(_) | Role::ProxyLeader(_) => {}
    }
}

/// The machine has a store for `task` of `journal`, and runs it next. The
/// journal controllers offer a new node themselves.
pub(crate) fn runs(task: Task, journal: &Description) {
    if !moonpool_buggify::shard::is_active() {
        return;
    }
    if let Role::Matchmaker(id) = task.role {
        let config = journal.config_of(task.role).expect("a task of its journal");
        let address = config.matchmakers[&id].clone();
        shard::join_matchmaker(&config, id, address, host);
    }
}

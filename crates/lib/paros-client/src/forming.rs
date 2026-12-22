//! What a cell that is being formed declares to a simulation.
//!
//! A plan names each first machine by its random id, and only that id may
//! format a store of the plan. So from the moment that a plan is drawn, the
//! id of a machine is data that the cell needs, also before the machine has
//! a store. The journals of the cell declare only what holds their records
//! (`paros_journal::shard`), so this module declares the ids, with `shard!`,
//! until `cell init` ends:
//!
//! - of the first members of each journal, a majority keeps its id, and the
//!   same for the first matchmakers;
//! - of all the machines of a journal, as many as it has first members, so
//!   that a spare can replace each member that is lost.
//!
//! A machine that starts with a new id takes its old one out
//! ([`lost`]), and the sets that named it need as many machines as before.
//!
//! Two runs of `cell init` can draw at the same time, so there can be more
//! than one **draft**. Once a machine holds a plan, no other draft can be
//! given ([`super::init`]).
//!
//! Nothing here runs outside a simulation.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use moonpool_buggify::shard;
use moonpool_buggify::shard::Keep;
use paros_control::cell::{Cell, Plan};
use paros_journal::config::{Address, JournalConfig};
use paros_journal_moonpool::address::host;

/// Some machines that a plan needs.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Needed {
    /// The hosts that still have the id of the plan.
    machines: BTreeSet<String>,
    /// How many of them the plan needs.
    least: usize,
}

/// The sets of each draft, by the name of their shard. The first part of
/// the name is the draft.
#[derive(Debug, Default)]
struct Drafts(BTreeMap<String, BTreeMap<String, Needed>>);

/// The name of the draft of `plan`: its control journal has a random id.
fn draft(plan: &Plan) -> String {
    format!("forming cell {}", plan.control().journal.0)
}

/// The configurations of the two journals of `plan`.
fn configs(plan: &Plan) -> [JournalConfig; 2] {
    let cell = Cell::formed(plan);
    [plan.control(), plan.election()].map(|booking| cell.describe(booking).config())
}

/// The sets that `plan` needs.
fn needs(plan: &Plan) -> BTreeMap<String, Needed> {
    let mut needs = BTreeMap::new();
    for config in configs(plan) {
        let first: Vec<&Address> = config.members.iter().map(|id| &config.nodes[id]).collect();
        let first_matchmakers = config.matchmaker_members.iter();
        let first_matchmakers = first_matchmakers.map(|id| &config.matchmakers[id]);
        let sets = [
            ("nodes", first, config.nodes.values().collect()),
            (
                "matchmakers",
                first_matchmakers.collect(),
                config.matchmakers.values().collect::<Vec<_>>(),
            ),
        ];
        for (role, first, all) in sets {
            let name = format!("{} journal {} {role}", draft(plan), config.journal.0);
            let hosts = |of: &[&Address]| of.iter().map(|at| host(at)).collect();
            let members = Needed {
                machines: hosts(&first),
                least: Keep::Majority.needs(first.len()),
            };
            let pool = Needed {
                machines: hosts(&all),
                least: first.len(),
            };
            needs.insert(format!("{name} pool"), pool);
            needs.insert(name, members);
        }
    }
    needs
}

fn declare(name: &str, needed: &Needed) {
    shard!(
        name,
        keep = Keep::AtLeast(needed.least),
        members = needed.machines.iter()
    );
}

fn end(draft: BTreeMap<String, Needed>) {
    for name in draft.into_keys() {
        shard!(name, gone);
    }
}

/// A run of `cell init` drew `plan`, for machines that answered it.
pub(crate) fn draw(plan: &Plan) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        let needs = needs(plan);
        for (name, needed) in &needs {
            declare(name, needed);
        }
        drafts.0.insert(draft(plan), needs);
    });
}

/// The run that drew `plan` never gives it: its machines changed.
pub(crate) fn drop_draft(plan: &Plan) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        end(drafts.0.remove(&draft(plan)).unwrap_or_default());
    });
}

/// The run gives `plan` to its machines from here on: the journals of the
/// cell declare their first members.
pub(crate) fn give(plan: &Plan) {
    for config in configs(plan) {
        paros_journal::shard::declare_first(&config, host);
    }
}

/// A machine holds `plan`: no other draft is ever given.
pub(crate) fn held(plan: &Plan) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        let kept = drafts.0.remove_entry(&draft(plan));
        for other in std::mem::take(&mut drafts.0).into_values() {
            end(other);
        }
        drafts.0.extend(kept);
    });
}

/// The cell is formed: each machine that has its id formatted its stores,
/// and the journals declare what they need.
pub(crate) fn formed() {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        for draft in std::mem::take(&mut drafts.0).into_values() {
            end(draft);
        }
    });
}

/// The machine at `socket` lost its id. It calls this before it makes its
/// new one.
pub fn lost(socket: SocketAddr) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        let socket = socket.to_string();
        for (name, needed) in drafts.0.values_mut().flatten() {
            if needed.machines.remove(&socket) {
                declare(name, needed);
            }
        }
    });
}

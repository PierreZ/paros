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
//! than one **draft**. While a machine holds a plan ([`took`]), no machine
//! takes another draft ([`super::init`]), so what the others declared ends.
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

/// What the drafts of a run declared, each by the name of its draft.
#[derive(Debug, Default)]
struct Drafts {
    /// The sets of each draft, by the name of their shard.
    needs: BTreeMap<String, BTreeMap<String, Needed>>,
    /// The journals of each draft that a run gave to a machine.
    given: BTreeMap<String, [JournalConfig; 2]>,
    /// The draft that machines hold, and those machines. While there is
    /// one, no other draft needs a machine.
    held: Option<(String, BTreeSet<SocketAddr>)>,
}

impl Drafts {
    /// Whether a machine holds another draft than `draft`.
    fn lost_to_another(&self, draft: &str) -> bool {
        self.held.as_ref().is_some_and(|(held, _)| held != draft)
    }

    /// Ends each declaration of every draft but `kept`.
    fn end_others(&mut self, kept: &str) {
        self.needs.retain(|draft, needs| {
            if draft != kept {
                end(needs);
            }
            draft == kept
        });
        self.given.retain(|draft, journals| {
            if draft != kept {
                journals.iter().for_each(paros_journal::shard::end_first);
            }
            draft == kept
        });
    }
}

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

fn end(needs: &BTreeMap<String, Needed>) {
    for name in needs.keys() {
        shard!(name, gone);
    }
}

/// A run of `cell init` drew `plan`, for machines that answered it.
pub(crate) fn draw(plan: &Plan) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        let draft = draft(plan);
        if drafts.lost_to_another(&draft) {
            return;
        }
        let needs = needs(plan);
        for (name, needed) in &needs {
            declare(name, needed);
        }
        drafts.needs.insert(draft, needs);
    });
}

/// The run that drew `plan` never gives it: its machines changed.
pub(crate) fn drop_draft(plan: &Plan) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        if let Some(needs) = drafts.needs.remove(&draft(plan)) {
            end(&needs);
        }
    });
}

/// The run gives `plan` to its machines from here on: the journals of the
/// cell declare their first members.
pub(crate) fn give(plan: &Plan) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        let draft = draft(plan);
        if drafts.lost_to_another(&draft) {
            return;
        }
        let journals = configs(plan);
        for config in &journals {
            paros_journal::shard::declare_first(config, host);
        }
        drafts.given.insert(draft, journals);
    });
}

/// The machine at `socket` has `plan` on its disk: while one machine holds
/// it, no other draft is taken. The machine calls this at each start too.
pub fn took(plan: &Plan, socket: SocketAddr) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        let draft = draft(plan);
        drafts.end_others(&draft);
        match &mut drafts.held {
            Some((held, by)) if *held == draft => {
                by.insert(socket);
            }
            held => *held = Some((draft, BTreeSet::from([socket]))),
        }
    });
}

/// The cell is formed: each machine that has its id formatted its stores,
/// and the journals declare what they need.
pub(crate) fn formed() {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        for needs in std::mem::take(&mut drafts.needs).values() {
            end(needs);
        }
    });
}

/// The machine at `socket` lost its id. It calls this before it makes its
/// new one.
pub fn lost(socket: SocketAddr) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        if let Some((_, by)) = &mut drafts.held {
            by.remove(&socket);
            if by.is_empty() {
                drafts.held = None;
            }
        }
        let socket = socket.to_string();
        for (name, needed) in drafts.needs.values_mut().flatten() {
            if needed.machines.remove(&socket) {
                declare(name, needed);
            }
        }
    });
}

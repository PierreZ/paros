//! What a cell or a journal that is being formed declares to a simulation.
//!
//! A plan names each first machine by its random id, and only that id may
//! format a store of the plan. So from the moment that a plan is drawn, the
//! id of a machine is data that the cell needs, also before the machine has
//! a store. The journals of the cell declare only what holds their records
//! (`paros_journal::shard`), so this module declares the ids, with `shard!`,
//! until `cell init` ends:
//!
//! - of the first members of each journal, all but the ones that its quorums can
//!   lose keep their id, and a majority of the first matchmakers;
//! - of all the machines of a journal, as many as it has first members, so
//!   that a spare can replace each member that is lost.
//!
//! A machine that starts with a new id takes its old one out
//! ([`lost`]), and the sets that named it need as many machines as before.
//!
//! Two runs of `cell init` can draw at the same time, so there can be more
//! than one **draft**. While a machine holds a plan ([`took`]), no machine of that
//! plan takes another draft ([`super::init`]), so what the others declared ends.
//! Only drafts that name one address compete: a run of a simulation can have more
//! than one cell, and no cell ends what another one declared.
//!
//! **A new journal** has the same need: its booking names its machines by
//! their ids, and they format its stores only when they read the booking. So
//! the controller declares it with [`book`] before it writes the booking, and
//! then asks every machine that it named as good for its id again: one that
//! lost its disk before the declaration shows there. The need ends when each
//! machine that has its id formatted its stores ([`formatted`]), or with
//! [`unbook`].
//!
//! Nothing here runs outside a simulation.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use moonpool_buggify::shard;
use moonpool_buggify::shard::Keep;
use paros_consensus::journal::JournalId;
use paros_control::cell::{Cell, Plan};
use paros_journal::config::{Address, JournalConfig};
use paros_journal::shard::keep_of;
use paros_journal_moonpool::address::host;

/// Some machines that a plan needs.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Needed {
    /// The hosts that still have the id of the plan.
    machines: BTreeSet<String>,
    /// How many of them the plan needs.
    least: usize,
}

/// The sets that something needs, by the name of their shard.
type Needs = BTreeMap<String, Needed>;

/// A new journal whose machines did not all format their stores yet.
#[derive(Debug)]
struct Booked {
    /// The control journal of the cell that books it.
    cell: JournalId,
    config: JournalConfig,
    needs: Needs,
    /// The hosts that have their id and did not format.
    waiting: BTreeSet<String>,
}

/// A plan that a run of `cell init` drew, or that a machine holds.
#[derive(Debug)]
struct Draft {
    /// The addresses of its machines.
    machines: BTreeSet<SocketAddr>,
    /// The sets that it needs.
    needs: Needs,
    /// Its journals, once a run gave it to a machine.
    given: Option<[JournalConfig; 2]>,
    /// The machines that hold it. While there is one, no draft that competes
    /// with this one needs a machine.
    held: BTreeSet<SocketAddr>,
}

impl Draft {
    fn new(plan: &Plan) -> Self {
        Self {
            machines: plan.machines().values().copied().collect(),
            needs: Needs::new(),
            given: None,
            held: BTreeSet::new(),
        }
    }

    /// Whether one machine could be in both plans, so that it takes one of them only.
    fn competes(&self, plan: &Plan) -> bool {
        let mut machines = plan.machines().values();
        machines.any(|at| self.machines.contains(at))
    }

    /// Ends what it declared.
    fn end(self) {
        end(&self.needs);
        let given = self.given.iter().flatten();
        given.for_each(paros_journal::shard::end_first);
    }
}

/// What a run declared: its drafts, each by its name, and its new journals.
#[derive(Debug, Default)]
struct Drafts {
    drafts: BTreeMap<String, Draft>,
    booked: BTreeMap<JournalId, Booked>,
}

impl Drafts {
    /// The draft of `plan`.
    fn of(&mut self, plan: &Plan) -> &mut Draft {
        let draft = self.drafts.entry(name(plan));
        draft.or_insert_with(|| Draft::new(plan))
    }

    /// Whether a machine holds a draft that competes with `plan`.
    fn lost_to_another(&self, plan: &Plan) -> bool {
        let kept = name(plan);
        let mut others = self.drafts.iter().filter(|(draft, _)| **draft != kept);
        others.any(|(_, draft)| !draft.held.is_empty() && draft.competes(plan))
    }

    /// Ends every draft that competes with `plan`.
    fn end_others(&mut self, plan: &Plan) {
        let kept = name(plan);
        let other = |name: &String, draft: &mut Draft| *name != kept && draft.competes(plan);
        let others = self.drafts.extract_if(.., other);
        others.for_each(|(_, draft)| draft.end());
    }

    /// The new journals that `of` names do not wait for the machine at
    /// `host` any more. A journal that waits for no machine declares by
    /// itself what it needs.
    fn no_longer_waits(&mut self, host: &str, of: impl Fn(JournalId) -> bool) {
        self.booked.retain(|journal, booked| {
            if of(*journal) {
                booked.waiting.remove(host);
            }
            if booked.waiting.is_empty() {
                end(&booked.needs);
            }
            !booked.waiting.is_empty()
        });
    }
}

/// The name of the draft of `plan`: its control journal has a random id.
fn name(plan: &Plan) -> String {
    format!("forming cell {}", plan.control().journal.0)
}

/// The configurations of the two journals of `plan`.
fn configs(plan: &Plan) -> [JournalConfig; 2] {
    let cell = Cell::formed(plan);
    [plan.control(), plan.election()].map(|booking| cell.describe(booking).config())
}

/// The sets that `plan` needs.
fn needs(plan: &Plan) -> Needs {
    let of = |config| journal_needs(&name(plan), config, |_| true);
    configs(plan).iter().flat_map(of).collect()
}

/// The sets that the journal of `config` needs, among the hosts that have
/// their id. `owner` begins the name of each shard.
fn journal_needs(owner: &str, config: &JournalConfig, has_id: impl Fn(&str) -> bool) -> Needs {
    let first: Vec<&Address> = config.members.iter().map(|id| &config.nodes[id]).collect();
    let first_matchmakers = config.matchmaker_members.iter();
    let first_matchmakers = first_matchmakers.map(|id| &config.matchmakers[id]);
    let sets = [
        (
            "nodes",
            keep_of(config),
            first,
            config.nodes.values().collect(),
        ),
        (
            "matchmakers",
            Keep::Majority,
            first_matchmakers.collect(),
            config.matchmakers.values().collect::<Vec<_>>(),
        ),
    ];
    let mut needs = Needs::new();
    for (role, keep, first, all) in sets {
        let name = format!("{owner} journal {} {role}", config.journal.0);
        let hosts = |of: &[&Address]| {
            let hosts = of.iter().map(|at| host(at));
            hosts.filter(|host| has_id(host)).collect()
        };
        let members = Needed {
            machines: hosts(&first),
            least: keep.needs(first.len()),
        };
        let pool = Needed {
            machines: hosts(&all),
            least: first.len(),
        };
        needs.insert(format!("{name} pool"), pool);
        needs.insert(name, members);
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

fn end(needs: &Needs) {
    for name in needs.keys() {
        shard!(name, gone);
    }
}

/// A run of `cell init` drew `plan`, for machines that answered it.
pub(crate) fn draw(plan: &Plan) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        if drafts.lost_to_another(plan) {
            return;
        }
        let needs = needs(plan);
        for (name, needed) in &needs {
            declare(name, needed);
        }
        drafts.of(plan).needs = needs;
    });
}

/// The run that drew `plan` never gives it: its machines changed.
pub(crate) fn drop_draft(plan: &Plan) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        end(&std::mem::take(&mut drafts.of(plan).needs));
    });
}

/// The run gives `plan` to its machines from here on: the journals of the
/// cell declare their first members.
pub(crate) fn give(plan: &Plan) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        if drafts.lost_to_another(plan) {
            return;
        }
        let journals = configs(plan);
        for config in &journals {
            paros_journal::shard::declare_first(config, host);
        }
        drafts.of(plan).given = Some(journals);
    });
}

/// The machine at `socket` has `plan` on its disk: while one machine holds
/// it, no draft that competes with it is taken. The machine calls this at each start too.
pub fn took(plan: &Plan, socket: SocketAddr) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        drafts.end_others(plan);
        drafts.of(plan).held.insert(socket);
    });
}

/// The cell of `plan` is formed: each machine that has its id formatted its stores,
/// and the journals declare what they need.
pub(crate) fn formed(plan: &Plan) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        let competing = drafts.drafts.values_mut();
        for draft in competing.filter(|draft| draft.competes(plan)) {
            end(&std::mem::take(&mut draft.needs));
        }
    });
}

/// The machine at `socket` lost its id. It calls this before it makes its
/// new one.
pub fn lost(socket: SocketAddr) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        for draft in drafts.drafts.values_mut() {
            draft.held.remove(&socket);
        }
        let socket = socket.to_string();
        let booked = drafts.booked.values_mut().map(|one| &mut one.needs);
        let drawn = drafts.drafts.values_mut().map(|one| &mut one.needs);
        for (name, needed) in drawn.chain(booked).flatten() {
            if needed.machines.remove(&socket) {
                declare(name, needed);
            }
        }
        drafts.no_longer_waits(&socket, |_| true);
    });
}

/// The controller of `cell` is about to write the booking of the journal of `config`.
/// `has_id` says of each host of the journal whether the machine there has
/// the id that the booking names. The caller asks each of those machines,
/// spares too, again after this call. It writes the booking only if they all
/// still have it, and else calls [`unbook`].
pub fn book(cell: &Cell, config: &JournalConfig, has_id: impl Fn(&str) -> bool) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        let needs = journal_needs("new", config, &has_id);
        for (name, needed) in &needs {
            declare(name, needed);
        }
        paros_journal::shard::declare_first(config, host);
        let hosts = config.nodes.values().chain(config.matchmakers.values());
        let booked = Booked {
            cell: cell.control().journal,
            config: config.clone(),
            needs,
            waiting: hosts.map(host).filter(|host| has_id(host)).collect(),
        };
        drafts.booked.insert(config.journal, booked);
    });
}

/// The booking of `journal` is not in the control journal, and never will be.
pub fn unbook(journal: JournalId) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        if let Some(booked) = drafts.booked.remove(&journal) {
            end(&booked.needs);
            paros_journal::shard::end_first(&booked.config);
        }
    });
}

/// Calls [`unbook`] for each new journal of `cell` that its control journal does not
/// hold. A controller calls it once it has the
/// control journal and read it to its end: a controller before it writes
/// nothing more.
pub fn unbook_others(cell: &Cell) {
    let held: BTreeSet<JournalId> = cell.bookings().map(|one| one.journal).collect();
    let control = cell.control().journal;
    let booked = moonpool_buggify::run::with(|drafts: &mut Drafts| {
        let of_cell = drafts.booked.iter().filter(|(_, one)| one.cell == control);
        let booked = of_cell.map(|(journal, _)| *journal);
        booked.filter(|one| !held.contains(one)).collect::<Vec<_>>()
    });
    booked.into_iter().flatten().for_each(unbook);
}

/// The new journals whose machines did not all format their stores yet, with the
/// hosts of these machines. For the judge of a simulation: once a cell is whole,
/// only a machine that is gone for good can be here.
#[must_use]
pub fn waiting() -> BTreeMap<JournalId, BTreeSet<String>> {
    let booked = moonpool_buggify::run::with(|drafts: &mut Drafts| {
        let booked = drafts.booked.iter();
        let waiting = booked.map(|(journal, booked)| (*journal, booked.waiting.clone()));
        waiting.collect()
    });
    booked.unwrap_or_default()
}

/// The machine at `socket` formatted each store that `journal` books on it.
pub fn formatted(journal: JournalId, socket: SocketAddr) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        drafts.no_longer_waits(&socket.to_string(), |one| one == journal);
    });
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use moonpool_buggify::shard::{Declaration, Sink, clear_sink, set_sink};
    use paros_control::cell::{CellId, CellIds, MachineId, TenantId, UniverseId, WriteLimits};

    use super::*;

    fn half() -> f64 {
        0.5
    }

    /// The names of the shards that stand.
    #[derive(Clone, Default)]
    struct Standing(Rc<RefCell<BTreeSet<String>>>);

    impl Sink for Standing {
        fn declare(&self, declaration: Declaration) {
            let mut names = self.0.borrow_mut();
            if declaration.sets.is_some() {
                names.insert(declaration.name);
            } else {
                names.remove(&declaration.name);
            }
        }
    }

    impl Standing {
        /// Runs `test` with the names that it reads.
        fn during(test: impl FnOnce(&Self)) {
            let standing = Self::default();
            moonpool_buggify::set_random_source(half);
            moonpool_buggify::buggify_init(0.0);
            set_sink(Box::new(standing.clone()));
            test(&standing);
            clear_sink();
            moonpool_buggify::buggify_reset();
        }

        /// The shards of the two journals of `plan`.
        fn of(&self, plan: &Plan) -> BTreeSet<String> {
            let journals = [plan.control(), plan.election()];
            let journals = journals.map(|booking| booking.journal.0.to_string());
            let names = self.0.borrow();
            let of_plan = names
                .iter()
                .filter(|name| journals.iter().any(|journal| name.contains(journal)));
            of_plan.cloned().collect()
        }
    }

    /// A cell with the ids from `first` on, on five machines of the network `net`.
    fn plan(first: u64, net: u8) -> Plan {
        let ids = CellIds {
            universe: UniverseId(first),
            cell: CellId(first + 1),
            tenant: TenantId(first + 2),
            control: JournalId(first + 3),
            election: JournalId(first + 4),
            catalog: JournalId(first + 5),
        };
        let machines = (1..=5).map(|host| {
            let at = SocketAddr::from(([10, 0, net, host], 4500));
            (MachineId(first + 10 + u64::from(host)), at)
        });
        Plan::new(ids, machines, WriteLimits::DEFAULT).expect("a plan")
    }

    fn at(plan: &Plan) -> SocketAddr {
        *plan.machines().values().next().expect("a machine")
    }

    #[test]
    fn a_cell_that_forms_ends_nothing_of_another_cell() {
        Standing::during(|standing| {
            let (one, other) = (plan(1_000_000, 1), plan(2_000_000, 2));
            draw(&one);
            give(&one);
            let declared = standing.of(&one);
            assert!(!declared.is_empty());
            draw(&other);
            give(&other);
            took(&other, at(&other));
            formed(&other);
            unbook_others(&Cell::formed(&other));
            assert_eq!(standing.of(&one), declared);
            assert!(!standing.of(&other).is_empty());
        });
    }

    #[test]
    fn a_draft_ends_when_a_machine_of_it_takes_another_one() {
        Standing::during(|standing| {
            let (one, other) = (plan(1_000_000, 1), plan(2_000_000, 1));
            draw(&one);
            give(&one);
            draw(&other);
            took(&other, at(&other));
            assert_eq!(standing.of(&one), BTreeSet::new());
            draw(&one);
            assert_eq!(
                standing.of(&one),
                BTreeSet::new(),
                "a machine holds the other"
            );
        });
    }

    #[test]
    fn a_controller_unbooks_only_the_new_journals_of_its_cell() {
        Standing::during(|standing| {
            let (one, other) = (plan(1_000_000, 1), plan(2_000_000, 2));
            let cells = [&one, &other].map(Cell::formed);
            // The booking of a new journal looks as the one of the election.
            let books = |plan: &Plan, cell: &Cell, id: u64| {
                let config = cell.describe(plan.election()).config();
                let config = JournalConfig {
                    journal: JournalId(id),
                    ..config
                };
                book(cell, &config, |_| true);
            };
            books(&one, &cells[0], 1_111_111);
            books(&other, &cells[1], 2_222_222);
            let stands = |id: &str| standing.0.borrow().iter().any(|name| name.contains(id));
            assert!(stands("1111111") && stands("2222222"));
            unbook_others(&cells[1]);
            assert!(stands("1111111"), "the journal of the other cell stays");
            assert!(!stands("2222222"), "no record holds it");
        });
    }
}

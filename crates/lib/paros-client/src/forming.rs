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
//! A replica has an index and no spare, and a machine with a new id does not run
//! the index of the old one. So a majority of the replicas of each journal keep
//! the id of their machine for as long as the journal lives, also when they
//! hold no record yet.
//!
//! A machine that starts with a new id takes its old one out
//! ([`lost`]), and the sets that named it need as many machines as before.
//!
//! Two runs of `cell init` can draw at the same time, so there can be more
//! than one **draft**. While a machine holds a plan ([`took`]), no machine
//! takes another draft ([`super::init`]), so what the others declared ends.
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
    config: JournalConfig,
    needs: Needs,
    /// The hosts that have their id and did not format.
    waiting: BTreeSet<String>,
}

/// The machines of the replicas of one journal, also after it is formed.
#[derive(Debug)]
struct Replicas {
    /// The draft that names the journal: a journal of the cell itself.
    draft: Option<String>,
    needs: Needs,
}

/// What a run declared: its drafts, each by its name, and its new journals.
#[derive(Debug, Default)]
struct Drafts {
    /// The sets of each draft, by the name of their shard.
    needs: BTreeMap<String, Needs>,
    /// The journals of each draft that a run gave to a machine.
    given: BTreeMap<String, [JournalConfig; 2]>,
    /// The draft that machines hold, and those machines. While there is
    /// one, no other draft needs a machine.
    held: Option<(String, BTreeSet<SocketAddr>)>,
    booked: BTreeMap<JournalId, Booked>,
    replicas: BTreeMap<JournalId, Replicas>,
}

impl Drafts {
    /// Whether a machine holds another draft than `draft`.
    fn lost_to_another(&self, draft: &str) -> bool {
        self.held.as_ref().is_some_and(|(held, _)| held != draft)
    }

    /// Declares the machines of the replicas of the journal of `config`, among
    /// the hosts that have their id.
    fn keep_replicas(
        &mut self,
        draft: Option<String>,
        config: &JournalConfig,
        has_id: impl Fn(&str) -> bool,
    ) {
        let hosts = config.replicas.iter().map(host);
        let needed = Needed {
            machines: hosts.filter(|host| has_id(host)).collect(),
            least: Keep::Majority.needs(config.replicas.len()),
        };
        let name = format!("journal {} replica machines", config.journal.0);
        declare(&name, &needed);
        let needs = Needs::from([(name, needed)]);
        self.replicas
            .insert(config.journal, Replicas { draft, needs });
    }

    /// The machine at `host` has its id no more.
    fn lose_id(&mut self, host: &str) {
        let booked = self.booked.values_mut().map(|one| &mut one.needs);
        let replicas = self.replicas.values_mut().map(|one| &mut one.needs);
        let all = self.needs.values_mut().chain(booked).chain(replicas);
        for (name, needed) in all.flatten() {
            if needed.machines.remove(host) {
                declare(name, needed);
            }
        }
        self.no_longer_waits(host, |_| true);
    }

    /// The journals that `of` names never live.
    fn end_replicas(&mut self, of: impl Fn(JournalId, Option<&str>) -> bool) {
        self.replicas.retain(|journal, replicas| {
            let ends = of(*journal, replicas.draft.as_deref());
            if ends {
                end(&replicas.needs);
            }
            !ends
        });
    }

    /// Ends each declaration of every draft but `kept`.
    fn end_others(&mut self, kept: &str) {
        self.end_replicas(|_, draft| draft.is_some_and(|draft| draft != kept));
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
fn draft(plan: &Plan) -> String {
    format!("forming cell {}", plan.control().journal.0)
}

/// The configurations of the two journals of `plan`.
fn configs(plan: &Plan) -> [JournalConfig; 2] {
    let cell = Cell::formed(plan);
    [plan.control(), plan.election()].map(|booking| cell.describe(booking).config())
}

/// The sets that `plan` needs.
fn needs(plan: &Plan) -> Needs {
    let of = |config| journal_needs(&draft(plan), config, |_| true);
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
        let draft = draft(plan);
        if drafts.lost_to_another(&draft) {
            return;
        }
        let needs = needs(plan);
        for (name, needed) in &needs {
            declare(name, needed);
        }
        for config in &configs(plan) {
            drafts.keep_replicas(Some(draft.clone()), config, |_| true);
        }
        drafts.needs.insert(draft, needs);
    });
}

/// The run that drew `plan` never gives it: its machines changed.
pub(crate) fn drop_draft(plan: &Plan) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        let dropped = draft(plan);
        if let Some(needs) = drafts.needs.remove(&dropped) {
            end(&needs);
        }
        drafts.end_replicas(|_, draft| draft == Some(&dropped));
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
        drafts.lose_id(&socket.to_string());
    });
}

/// The controller is about to write the booking of the journal of `config`.
/// `has_id` says of each host of the journal whether the machine there has
/// the id that the booking names. The caller asks each of those machines,
/// spares too, again after this call. It writes the booking only if they all
/// still have it, and else calls [`unbook`].
pub fn book(config: &JournalConfig, has_id: impl Fn(&str) -> bool) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        let needs = journal_needs("new", config, &has_id);
        for (name, needed) in &needs {
            declare(name, needed);
        }
        drafts.keep_replicas(None, config, &has_id);
        paros_journal::shard::declare_first(config, host);
        let hosts = config.nodes.values().chain(config.matchmakers.values());
        let booked = Booked {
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
        drafts.end_replicas(|one, _| one == journal);
    });
}

/// Calls [`unbook`] for each new journal that the control journal does not
/// hold: `held` says which ones it does. A controller calls it once it has the
/// control journal and read it to its end: a controller before it writes
/// nothing more.
pub fn unbook_others(held: impl Fn(JournalId) -> bool) {
    let booked = moonpool_buggify::run::with(|drafts: &mut Drafts| {
        drafts.end_replicas(|one, draft| draft.is_none() && !held(one));
        let booked = drafts.booked.keys().copied();
        booked.filter(|one| !held(*one)).collect::<Vec<_>>()
    });
    booked.into_iter().flatten().for_each(unbook);
}

/// The machine at `socket` formatted each store that `journal` books on it.
pub fn formatted(journal: JournalId, socket: SocketAddr) {
    moonpool_buggify::run::with(|drafts: &mut Drafts| {
        drafts.no_longer_waits(&socket.to_string(), |one| one == journal);
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    use paros_consensus::NodeId;
    use paros_consensus::membership::MatchmakerId;

    /// A journal whose three replicas are at three machines.
    fn config(journal: u64) -> JournalConfig {
        let node = [(NodeId(1), Address::from("10.0.1.1:4500"))];
        let matchmaker = [(MatchmakerId(1), Address::from("10.0.1.1:4500"))];
        let replicas = (1..=3).map(|n| Address(format!("10.0.1.{n}:4500")));
        JournalConfig::new(JournalId(journal), node, matchmaker).with_replicas(replicas)
    }

    /// The machines that keep their id for the replicas of `journal`, and how
    /// many of them must.
    fn kept(drafts: &Drafts, journal: u64) -> Option<(usize, usize)> {
        let replicas = drafts.replicas.get(&JournalId(journal))?;
        let needed = replicas.needs.values().next()?;
        Some((needed.machines.len(), needed.least))
    }

    #[test]
    fn a_majority_of_the_replicas_keep_their_machine_while_the_journal_lives() {
        let mut drafts = Drafts::default();
        drafts.keep_replicas(None, &config(1), |_| true);
        assert_eq!(kept(&drafts, 1), Some((3, 2)));
        // One machine can go, and then no other one.
        drafts.lose_id("10.0.1.2:4500");
        drafts.lose_id("10.0.1.9:4500");
        assert_eq!(kept(&drafts, 1), Some((2, 2)));
        // A machine that had no id at the booking never counts.
        drafts.keep_replicas(None, &config(2), |host| host != "10.0.1.3:4500");
        assert_eq!(kept(&drafts, 2), Some((2, 2)));
    }

    #[test]
    fn the_replicas_of_a_draft_that_no_machine_takes_keep_nothing() {
        let mut drafts = Drafts::default();
        drafts.keep_replicas(Some("taken".to_owned()), &config(1), |_| true);
        drafts.keep_replicas(Some("other".to_owned()), &config(2), |_| true);
        drafts.keep_replicas(None, &config(3), |_| true);
        drafts.end_others("taken");
        assert_eq!(kept(&drafts, 1), Some((3, 2)));
        assert_eq!(kept(&drafts, 2), None);
        assert_eq!(kept(&drafts, 3), Some((3, 2)));
    }
}

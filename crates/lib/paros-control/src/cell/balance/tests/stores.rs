//! The rules of a move of a journal, and the tests of [`EvenStores`].

use paros_consensus::membership::QuorumSystem;

use super::*;
use crate::cell::placement::{Booking, Wanted, place};
use crate::cell::shape::{IndexRole, Shape};
use crate::cell::team::{Loads, Now, TEAMS_PER_MACHINE, open};

const TWO_AT_A_TIME: &str = "another journal has a target";
const SPARES: &str = "the new team has too many or too few spares";
const SCATTERS: &str = "a team of the cell has the same members and other spares";
const TOO_MANY: &str = "the cell wants no new team, or another one";
const KEEPS_NOT: &str = "a machine of both teams loses a store";
const PLACES: &str = "the stores do not fill the new team";
const UNEVEN: &str = "the machine that gives and the one that takes do not end closer";

/// Fewer than [`SEEDS`]: the judge looks at every journal and every team.
const STORE_SEEDS: std::ops::Range<u64> = 0..400;

/// The rules of a move of a journal.
const RULES: [&str; 8] = [
    HEALS,
    SILENT,
    NOT_STEADY,
    TWO_AT_A_TIME,
    SPARES,
    SCATTERS,
    TOO_MANY,
    UNEVEN,
];

impl Described {
    /// The spares that a team of `members` members has.
    fn spares(&self, members: usize) -> usize {
        Shape::SPARES.min(self.machines.len() - members)
    }

    /// Whether a journal can stay on `team`: each machine is steady, it has the right count of
    /// spares, and it is the first team with its members.
    fn good(&self, seen: &Snapshot, team: &Team) -> bool {
        let whole = |team: &Team| {
            team.machines().all(|on| self.steady(on))
                && team.spares().len() == self.spares(team.members().len())
        };
        let mut same = seen.teams.keys();
        let first = same.find(|one| one.members() == team.members() && whole(one));
        whole(team) && first.is_none_or(|first| first == team)
    }

    /// Whether `journal` can stay where it is: its team is good, and has each store of it.
    pub(super) fn at_home(&self, seen: &Snapshot, journal: &JournalLoad) -> bool {
        let on = |on| journal.team.machines().any(|one| one == on);
        let mut tasks = journal.tasks.iter();
        self.good(seen, &journal.team) && tasks.all(|(role, at)| is_helper(*role) || on(*at))
    }

    /// Whether the cell wants a team of `members` members more, at the most: the copysets
    /// rule of `team.rs`.
    fn wants_a_team(&self, seen: &Snapshot, members: usize) -> bool {
        let steady = |on: &MachineId| self.steady(*on);
        let machines: Vec<MachineId> = self.machines.keys().copied().filter(steady).collect();
        let teams = seen.teams.keys();
        let teams = teams.filter(|team| team.members().len() == members && self.good(seen, team));
        let teams: Vec<&Team> = teams.collect();
        let of = |on: &MachineId| {
            teams
                .iter()
                .filter(|team| team.members().contains(on))
                .count()
        };
        teams.len() * members < TEAMS_PER_MACHINE * machines.len()
            || machines.iter().any(|on| of(on) < 2)
    }

    pub(super) fn journal_breaks(
        &self,
        seen: &Snapshot,
        key: JournalKey,
        to: &Team,
    ) -> Option<&'static str> {
        let journal = &self.journals[&key];
        let (from, members) = (&journal.team, to.members().len());
        let mut known = seen.teams.keys().filter(|team| self.good(seen, team));
        if seen.targets > 0 {
            Some(TWO_AT_A_TIME)
        } else if !journal.whole {
            Some(HEALS)
        } else if !journal
            .tasks
            .iter()
            .all(|(role, on)| is_helper(*role) || self.answers(*on))
        {
            Some(SILENT)
        } else if !to.machines().all(|on| self.steady(on)) {
            Some(NOT_STEADY)
        } else if members != from.members().len() || to.spares().len() != self.spares(members) {
            Some(SPARES)
        } else if !self.good(seen, to) {
            Some(SCATTERS)
        } else if from.members() != to.members()
            && !known.any(|team| team == to)
            && !(self.wants_a_team(seen, members) && self.targets(seen).contains(to))
        {
            Some(TOO_MANY)
        } else {
            self.places_break(seen, journal, to)
        }
    }

    /// The rule that the stores of `journal` break on the team `to`.
    fn places_break(
        &self,
        seen: &Snapshot,
        journal: &JournalLoad,
        to: &Team,
    ) -> Option<&'static str> {
        let stores = |tasks: &[(Role, MachineId)], on: MachineId| -> BTreeSet<&'static str> {
            let on = tasks
                .iter()
                .filter(|(role, at)| *at == on && !is_helper(*role));
            on.map(|(role, _)| role.name()).collect()
        };
        let team: BTreeSet<MachineId> = to.machines().collect();
        let next = seen.carried(journal, to);
        let count = |tasks: &[(Role, MachineId)], like: Role| {
            let same = tasks.iter().filter(|(role, _)| role.name() == like.name());
            let on: BTreeSet<MachineId> = same.clone().map(|(_, on)| *on).collect();
            let outside = on.difference(&team).count();
            (same.count(), on.len(), outside)
        };
        let of = |role| count(&next, role);
        let nodes = of(Role::Node(NodeId(0)));
        let matchmakers = of(Role::Matchmaker(MatchmakerId(0)));
        let replicas = of(Role::Replica(0));
        let helpers = |tasks: &[(Role, MachineId)]| -> Vec<_> {
            let helpers = tasks.iter().filter(|(role, _)| is_helper(*role));
            helpers.copied().collect()
        };
        let size = team.len();
        let had = count(&journal.tasks, Role::Replica(0)).0;
        if !team
            .iter()
            .all(|on| stores(&next, *on).is_superset(&stores(&journal.tasks, *on)))
        {
            return Some(KEEPS_NOT);
        }
        if nodes != (size, size, 0)
            || matchmakers.0 != matchmakers.1
            || matchmakers.0 < size.min(Shape::MATCHMAKERS + Shape::SPARES)
            || matchmakers.2 != 0
            || replicas != (had, had, 0)
            || helpers(&next) != helpers(&journal.tasks)
        {
            return Some(PLACES);
        }
        // A journal that is not at home moves, also when the cell is then less even.
        if !self.at_home(seen, journal) {
            return None;
        }
        let ends = |on: &MachineId| {
            seen.stores(*on) + stores(&next, *on).len() - stores(&journal.tasks, *on).len()
        };
        // Each store that goes, from the machine that had it to the one that has it now.
        let went = journal.tasks.iter().filter_map(|(role, from)| {
            let now = next.iter().find(|(other, _)| other == role)?;
            (now.1 != *from).then_some((*from, now.1))
        });
        let went: Vec<(MachineId, MachineId)> = went.collect();
        let even = went.iter().all(|(from, to)| {
            let before = seen.stores(*from).saturating_sub(seen.stores(*to));
            ends(from).abs_diff(ends(to)) < before
        });
        (!even || went.is_empty()).then_some(UNEVEN)
    }

    /// The teams that a journal can go to: the ones of the cell, and the one that it builds
    /// for each count of members.
    fn targets(&self, seen: &Snapshot) -> Vec<Team> {
        let machines = self.machines.keys();
        let machines = machines.map(|on| (*on, self.steady(*on), seen.stores(*on)));
        let loads = Loads::of_stores(machines);
        let teams: BTreeSet<Team> = seen.teams.keys().cloned().collect();
        let new = [3, 4].map(|members| open(&loads, teams.clone(), members).new);
        let new = new.into_iter().flatten();
        let new = new.map(|team| Team::new(team.members().to_vec(), team.spares().to_vec()));
        teams.into_iter().chain(new).collect()
    }

    /// Whether one move that the rules allow makes the cell more even, or brings a journal home.
    fn one_journal_helps(&self) -> bool {
        let seen = self.snapshot();
        let targets = self.targets(&seen);
        self.journals.values().any(|journal| {
            let steady = self.on_steady(journal);
            let mut to = targets.iter();
            let allowed = |to: &Team| self.breaks(&seen, &to_team(journal.journal, to)).is_none();
            steady && to.any(allowed)
        })
    }

    /// Whether each machine of the team of `journal`, and each one with a store of it, is
    /// steady.
    fn on_steady(&self, journal: &JournalLoad) -> bool {
        let mut stores = journal.tasks.iter().filter(|(role, _)| !is_helper(*role));
        journal.team.machines().all(|on| self.steady(on)) && stores.all(|(_, on)| self.steady(*on))
    }

    /// How many journals are not at home and can go there: they are whole, their machines
    /// are steady, and the cell has enough such machines for their spares.
    fn not_at_home(&self) -> usize {
        let seen = self.snapshot();
        let steady = self.machines.keys().filter(|on| self.steady(**on)).count();
        let bad = self.journals.values().filter(|journal| {
            let members = journal.team.members().len();
            journal.whole
                && self.on_steady(journal)
                && steady >= members + self.spares(members)
                && !self.at_home(&seen, journal)
        });
        bad.count()
    }

    /// The least and the most stores of a machine.
    fn stores(&self) -> (usize, usize) {
        let counts = self.store_counts();
        let (least, most) = (counts.iter().min(), counts.iter().max());
        (*least.expect("a machine"), *most.expect("a machine"))
    }

    fn store_counts(&self) -> Vec<usize> {
        let seen = self.snapshot();
        self.machines.keys().map(|on| seen.stores(*on)).collect()
    }

    /// Books the journal `n` as `booking` says.
    fn book_as(&mut self, n: usize, booking: &Booking) {
        let on = |seats: &BTreeMap<NodeId, MachineId>| seats.values().copied().collect();
        let load = JournalLoad {
            journal: key(n),
            tasks: booking.tasks().collect(),
            whole: true,
            team: Team::new(on(&booking.nodes.members), on(&booking.nodes.spares)),
            target: None,
        };
        self.journals.insert(load.journal, load);
    }

    /// Books one journal for each one of `shapes` with the rules of the cell, on the
    /// machines 1 to `used`.
    fn placed(&mut self, shapes: impl Iterator<Item = Shape>, used: usize) {
        let mut booked: Vec<Booking> = Vec::new();
        for (n, shape) in shapes.enumerate() {
            let wanted = Wanted {
                tenant: TenantId(1),
                journal: JournalId(n as u64),
                shape,
            };
            let machines = (1..=used).map(|on| (machine(on), true));
            let next = 1 + 1000 * n as u64;
            let new = place(wanted, machines, booked.iter(), &Now::default(), next);
            booked.push(new.expect("enough machines"));
        }
        for (n, booking) in booked.iter().enumerate() {
            self.book_as(n, booking);
        }
    }

    /// Another machine takes the spare `gone` of the journal `n`, or gets one spare more
    /// when `gone` is `None`.
    fn scatter(&mut self, n: usize, gone: Option<MachineId>, on: MachineId) {
        let journal = self.journals.get_mut(&key(n)).expect("a journal");
        let mut spares = journal.team.spares().to_vec();
        spares.retain(|spare| Some(*spare) != gone);
        spares.push(on);
        journal.team = Team::new(journal.team.members().to_vec(), spares);
        let tasks = &mut journal.tasks;
        for (_, at) in tasks.iter_mut().filter(|(role, _)| !is_helper(*role)) {
            if Some(*at) == gone {
                *at = on;
            }
        }
        if gone.is_none() {
            tasks.push((Role::Node(NodeId(900)), on));
            tasks.push((Role::Matchmaker(MatchmakerId(901)), on));
        }
    }
}

fn to_team(journal: JournalKey, to: &Team) -> Move {
    let to = to.clone();
    Move::Journal { journal, to }
}

/// A random cell of 4 to 15 machines and up to 24 journals of two shapes, placed by the rules of
/// the cell on the first machines only. With `faults`, machines are silent or came back a
/// short time ago, journals heal, and some have another spare or one more.
fn random_stores(seed: u64, faults: bool) -> Described {
    let mut draw = Draw(seed);
    let count = 4 + draw.below(12);
    let used = 4 + draw.below(count - 3);
    let mut cell = Described::of(count);
    let of_three = Shape::new(QuorumSystem::Majority).with(IndexRole::Replica, 3);
    let (journals, small) = (draw.below(25), draw.below(3));
    let shapes: Vec<Shape> = (0..journals)
        .map(|_| {
            if draw.below(3) < small {
                of_three
            } else {
                Shape::CELL
            }
        })
        .collect();
    cell.placed(shapes.into_iter(), used);
    if !faults {
        return cell;
    }
    for n in 0..journals {
        let team = cell.journals[&key(n)].team.clone();
        let on = machine(1 + draw.below(count));
        let gone = team
            .spares()
            .first()
            .copied()
            .filter(|_| draw.below(2) == 0);
        if draw.below(4) == 0 && team.machines().all(|one| one != on) {
            cell.scatter(n, gone, on);
        }
        let journal = cell.journals.get_mut(&key(n)).expect("a journal");
        journal.whole = draw.below(4) > 0;
        // A heal can put a replica or a matchmaker on a machine that has no node.
        if draw.below(6) == 0 {
            let index = draw.below(journal.tasks.len());
            let has = |on| {
                journal
                    .tasks
                    .iter()
                    .any(|(role, at)| at == on && !is_helper(*role))
            };
            let on = machine(1 + draw.below(count));
            let (role, _) = journal.tasks[index];
            if !has(&on) && matches!(role, Role::Replica(_) | Role::Matchmaker(_)) {
                journal.tasks[index].1 = on;
            }
        }
    }
    if draw.below(2) == 0 {
        let since = NOW.checked_sub(STEADY / 2);
        let silent = draw.below(2) == 0;
        cell.join([1 + draw.below(count)], since.filter(|_| !silent));
    }
    cell
}

fn rest(cell: &mut Described) -> Result<Run, &'static str> {
    run_to_rest(&EvenStores::default(), cell)
}

#[test]
fn every_placed_cell_ends_when_no_journal_makes_it_more_even() {
    let (mut moves, mut again) = (0, 0);
    for seed in STORE_SEEDS {
        let mut cell = random_stores(seed, false);
        let run = rest(&mut cell).unwrap_or_else(|rule| panic!("seed {seed}: {rule}"));
        assert!(!cell.one_journal_helps(), "seed {seed}: {cell:?}");
        moves += run.moves.len();
        again += run.again;
    }
    // A journal seldom moves a second time to make the cell more even.
    assert!(moves > 1000, "{moves} moves");
    assert!(again * 20 < moves, "{again} of {moves}");
}

#[test]
fn a_cell_with_faults_ends_with_each_journal_at_home() {
    let mut mended = 0;
    for seed in STORE_SEEDS {
        let mut cell = random_stores(seed, true);
        mended += cell.not_at_home();
        let run = rest(&mut cell).unwrap_or_else(|rule| panic!("seed {seed}: {rule}"));
        let mut moves = run.moves.iter();
        let journals = moves.all(|one| matches!(one, Move::Journal { .. }));
        assert!(journals, "seed {seed}");
        assert_eq!(cell.not_at_home(), 0, "seed {seed}: {cell:?}");
        assert!(!cell.one_journal_helps(), "seed {seed}: {cell:?}");
    }
    assert!(mended > 500, "{mended} journals not at home");
}

/// A big cell: the rules of the cell place one journal for each team, then each team gets
/// journals with the same places.
fn big(machines: usize, journals: usize) -> Described {
    let mut cell = Described::of(machines);
    let teams = 5 * machines / 4;
    cell.placed((0..teams).map(|_| Shape::CELL), machines);
    for n in teams..journals {
        let journal = key(n);
        let same = cell.journals[&key(n % teams)].clone();
        cell.journals
            .insert(journal, JournalLoad { journal, ..same });
    }
    cell
}

#[test]
fn a_store_outside_the_team_goes_home_first() {
    let mut cell = uneven();
    let journal = cell.journals.get_mut(&key(5)).expect("a journal");
    let team = journal.team.clone();
    let mut tasks = journal.tasks.iter_mut();
    let replica = tasks.find(|(role, _)| *role == Role::Replica(0));
    replica.expect("a replica").1 = machine(9);
    assert_eq!(next(&cell), Some((key(5), team.clone())));
    let mut seen = cell.snapshot();
    seen.after(&to_team(key(5), &team));
    assert!(Described::from(&seen).at_home(&seen, &seen.journals[&key(5)]));
    // The balancer moves no such journal while that machine is not steady.
    for journal in cell.journals.values_mut() {
        let mut tasks = journal.tasks.iter_mut();
        let replica = tasks.find(|(role, _)| *role == Role::Replica(0));
        replica.expect("a replica").1 = machine(9);
    }
    cell.join([9], None);
    assert_eq!(next(&cell), None);
}

#[test]
fn a_cell_of_one_petabyte_gives_stores_to_ten_new_machines() {
    // 2500 journals of 400 GB each. No balancer reads the bytes, so no number has them.
    let (machines, journals) = (100, 2500);
    let mut cell = big(machines, journals);
    let old = cell.stores();
    cell.join(machines + 1..=machines + 10, Some(Duration::ZERO));

    let run = rest(&mut cell).expect("no rule broken");

    let sum: usize = cell.store_counts().iter().sum();
    let mean = sum / cell.machines.len();
    let ends = cell.stores();
    let far = (mean - ends.0).max(ends.1 - mean);
    assert!(far * 10 <= mean, "{old:?}, then {ends:?} around {mean}");
    let teams = cell.snapshot().teams.len();
    let wanted = (TEAMS_PER_MACHINE * cell.machines.len()).div_ceil(4);
    assert!(teams <= wanted, "{teams} teams");
    // Fewer moves than two times the journals that fill ten machines.
    let fill = 10 * mean / 14 * 6;
    assert!(run.moves.len() < 2 * fill, "{} moves", run.moves.len());
    assert!(run.again * 20 < run.moves.len(), "{} again", run.again);
    // The cell has 65 000 tasks, and each call of the balancer looks at a part of them.
    assert!(run.looks < 40_000, "{} looks", run.looks);
}

#[test]
fn the_cell_of_the_playground_gives_stores_to_the_new_machines() {
    // Two journals of a cell of five, then two machines join.
    let mut cell = Described::of(5);
    cell.placed([Shape::CELL; 2].into_iter(), 5);
    assert_eq!(cell.store_counts(), [4, 4, 6, 6, 6]);
    cell.join(6..=7, Some(Duration::ZERO));

    let run = rest(&mut cell).expect("no rule broken");

    // Each journal gets its second spare, then each one goes to a team with both machines.
    assert_eq!(run.moves.len(), 4);
    assert_eq!(cell.store_counts(), [4, 4, 6, 3, 3, 4, 4]);
}

fn next(cell: &Described) -> Option<(JournalKey, Team)> {
    let next = EvenStores::default().next(&cell.snapshot());
    next.map(|one| match one {
        Move::Journal { journal, to } => (journal, to),
        Move::Task { .. } => panic!("not a journal: {one:?}"),
    })
}

/// Twelve journals on the machines 1 to 6 of a cell of nine.
fn uneven() -> Described {
    let mut cell = Described::of(9);
    cell.placed([Shape::CELL; 12].into_iter(), 6);
    cell
}

#[test]
fn one_journal_moves_at_a_time() {
    let mut cell = uneven();
    let (key, to) = next(&cell).expect("the machines 7 to 9 are empty");
    cell.journals.get_mut(&key).expect("a journal").target = Some(to.clone());
    assert_eq!(next(&cell), None);
    // At its end the next one moves.
    let mut seen = cell.snapshot();
    seen.after(&to_team(key, &to));
    assert!(EvenStores::default().next(&seen).is_some());
}

#[test]
fn a_machine_takes_stores_after_the_whole_window() {
    let mut cell = uneven();
    let since = NOW.checked_sub(STEADY).expect("late");
    let new = |to: &Team| to.machines().any(|on| on > machine(6));
    cell.join(7..=9, Some(since + Duration::from_nanos(1)));
    assert!(next(&cell).is_none_or(|(_, to)| !new(&to)));
    cell.join(7..=9, Some(since));
    assert!(next(&cell).is_some_and(|(_, to)| new(&to)));
}

#[test]
fn a_journal_that_heals_keeps_its_team() {
    let mut cell = uneven();
    let (first, _) = next(&cell).expect("a move");
    cell.journals.get_mut(&first).expect("a journal").whole = false;
    assert!(next(&cell).is_some_and(|(second, _)| second != first));
    for journal in cell.journals.values_mut() {
        journal.whole = false;
    }
    assert_eq!(next(&cell), None);
}

#[test]
fn the_journals_that_the_heals_scattered_share_one_team_again() {
    // Three journals of one team in a cell of ten. Two of them have another spare.
    let mut cell = Described::of(10);
    cell.placed([Shape::CELL].into_iter(), 6);
    let same = cell.journals[&key(0)].clone();
    let old = same.team.spares()[0];
    for n in 1..3 {
        let journal = key(n);
        cell.journals.insert(
            journal,
            JournalLoad {
                journal,
                ..same.clone()
            },
        );
        cell.scatter(n, Some(old), machine(8 + n));
    }
    let members = |cell: &Described| -> BTreeSet<Team> {
        cell.journals.values().map(|one| one.team.clone()).collect()
    };
    assert_eq!(members(&cell).len(), 3);
    for n in 1..3 {
        assert_eq!(next(&cell), Some((key(n), same.team.clone())));
        let mut seen = cell.snapshot();
        seen.after(&to_team(key(n), &same.team));
        cell = Described::from(&seen);
    }
    assert_eq!(members(&cell).len(), 1);
}

/// The first move of a journal that breaks `rule` and no rule before it. It looks at everything.
struct BrokenStores {
    rule: &'static str,
}

impl Balancer for BrokenStores {
    fn next(&self, seen: &Snapshot) -> Option<Move> {
        let cell = Described::from(seen);
        let mut to: Vec<Team> = cell.targets(seen);
        // Each team also with another machine in place of its last member or spare, and with a
        // spare less.
        for team in to.clone() {
            for on in cell
                .machines
                .keys()
                .filter(|on| team.machines().all(|one| one != **on))
            {
                let (mut members, mut spares) = (team.members().to_vec(), team.spares().to_vec());
                members.pop();
                members.push(*on);
                to.push(Team::new(members, spares.clone()));
                spares.pop();
                to.push(Team::new(team.members().to_vec(), spares.clone()));
                spares.push(*on);
                to.push(Team::new(team.members().to_vec(), spares));
            }
        }
        let moves = cell.journals.keys();
        let mut moves = moves.flat_map(|journal| to.iter().map(|to| to_team(*journal, to)));
        moves.find(|one| cell.breaks(seen, one) == Some(self.rule))
    }
}

#[test]
fn a_balancer_of_journals_that_breaks_a_rule_turns_red() {
    for rule in RULES {
        let mut red = (0..100).map(|seed| {
            let mut cell = match rule {
                // Enough journals for each team that the cell wants.
                TOO_MANY => {
                    let mut full = Described::of(9);
                    full.placed([Shape::CELL; 24].into_iter(), 9);
                    full
                }
                _ => random_stores(seed, true),
            };
            if rule == TWO_AT_A_TIME
                && let Some(mut journal) = cell.journals.first_entry()
            {
                let team = journal.get().team.clone();
                journal.get_mut().target = Some(team);
            }
            run_to_rest(&BrokenStores { rule }, &mut cell)
        });
        let red = red.any(|run| run.is_err_and(|found| found == rule));
        assert!(red, "{rule}");
    }
}

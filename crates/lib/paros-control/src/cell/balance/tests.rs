//! One harness for every [`Balancer`]: a [`Described`] cell is only numbers, and
//! [`run_to_rest`] judges each move on them, with rules of its own. Here are the tests of
//! [`EvenHelpers`], and in `stores` the rules and the tests of [`EvenStores`].

mod stores;

use paros_consensus::NodeId;
use paros_consensus::membership::MatchmakerId;

use super::*;

/// The time of each cell here, and the window of [`EvenHelpers::default`].
const NOW: Duration = Duration::from_hours(1);
const STEADY: Duration = Duration::from_mins(1);

const HEALS: &str = "the journal heals";
const SILENT: &str = "the machine that gives is silent";
const NOT_STEADY: &str = "the new machine is silent, or not steady yet";
const SAME_ROLE: &str = "the new machine has a task of the same role";
const COMES_BACK: &str = "a task comes back to a machine that it left";
const BAD_AGAIN: &str = "a journal goes home a second time";
const NOT_LESS: &str = "the sum of the squares of the counts of stores is not smaller";
const NOT_PURE: &str = "the same snapshot gives another move";

/// The four roles of the helpers.
const HELPERS: [fn(usize) -> Role; 4] = [
    |n| Role::Controller(NodeId(n as u64)),
    Role::Batcher,
    Role::Unbatcher,
    Role::ProxyLeader,
];

fn machine(n: usize) -> MachineId {
    MachineId(n as u64)
}

fn key(n: usize) -> JournalKey {
    (TenantId(1), JournalId(n as u64))
}

/// A cell as numbers.
#[derive(Clone, Debug, Default)]
struct Described {
    machines: BTreeMap<MachineId, MachineLoad>,
    journals: BTreeMap<JournalKey, JournalLoad>,
}

impl Described {
    /// Machines 1 to `count`, which answer for `STEADY`.
    fn of(count: usize) -> Self {
        let mut cell = Self::default();
        cell.join(1..=count, Some(NOW.checked_sub(STEADY).expect("late")));
        cell
    }

    fn join(&mut self, ids: impl IntoIterator<Item = usize>, answers_since: Option<Duration>) {
        let ids = ids.into_iter().map(machine);
        let load = MachineLoad { answers_since };
        self.machines.extend(ids.map(|id| (id, load)));
    }

    fn book(&mut self, n: usize, whole: bool, tasks: Vec<(Role, usize)>) {
        let tasks = tasks.into_iter().map(|(role, on)| (role, machine(on)));
        let load = JournalLoad {
            journal: key(n),
            tasks: tasks.collect(),
            whole,
            team: Team::new(Vec::new(), Vec::new()),
            target: None,
        };
        self.journals.insert(load.journal, load);
    }

    fn snapshot(&self) -> Snapshot {
        Snapshot::new(NOW, self.machines.clone(), self.journals.values().cloned())
    }

    /// The helpers of each machine that answers.
    fn counts(&self) -> BTreeMap<MachineId, usize> {
        let mut counts = self.all_counts();
        counts.retain(|id, _| self.machines[id].answers_since.is_some());
        counts
    }

    /// The helpers of each machine, the silent ones too.
    fn all_counts(&self) -> BTreeMap<MachineId, usize> {
        let ids = self.machines.keys();
        let mut counts: BTreeMap<MachineId, usize> = ids.map(|id| (*id, 0)).collect();
        let tasks = self.journals.values().flat_map(|one| &one.tasks);
        for (_, on) in tasks.filter(|(role, _)| is_helper(*role)) {
            if let Some(count) = counts.get_mut(on) {
                *count += 1;
            }
        }
        counts
    }

    fn spread(&self) -> usize {
        let counts = self.counts();
        let most = counts.values().max().expect("a machine answers");
        most - counts.values().min().expect("a machine answers")
    }

    /// The fewest moves that end with a spread of 1 at most, when nothing holds a task.
    fn fewest_moves(&self) -> usize {
        let mut counts: Vec<usize> = self.counts().into_values().collect();
        counts.sort_unstable_by(|a, b| b.cmp(a));
        let sum: usize = counts.iter().sum();
        let (each, more) = (sum / counts.len(), sum % counts.len());
        let ends = (0..).map(|place| each + usize::from(place < more));
        let gives = counts.iter().zip(ends);
        gives.map(|(count, end)| count.saturating_sub(end)).sum()
    }

    /// The rule of every balancer that `one` breaks. `seen` is the snapshot of this cell.
    fn breaks(&self, seen: &Snapshot, one: &Move) -> Option<&'static str> {
        let (key, role, from, to) = match one {
            Move::Task {
                journal,
                role,
                from,
                to,
            } => (journal, role, from, to),
            Move::Journal { journal, to } => return self.journal_breaks(seen, *journal, to),
        };
        let journal = &self.journals[key];
        let mut on_to = journal.tasks.iter().filter(|(_, on)| on == to);
        if !journal.whole {
            Some(HEALS)
        } else if !self.answers(*from) {
            Some(SILENT)
        } else if !self.steady(*to) {
            Some(NOT_STEADY)
        } else if on_to.any(|(other, _)| other.name() == role.name()) {
            Some(SAME_ROLE)
        } else {
            None
        }
    }

    fn since(&self, on: MachineId) -> Option<Duration> {
        self.machines.get(&on).and_then(|load| load.answers_since)
    }

    fn answers(&self, on: MachineId) -> bool {
        self.since(on).is_some()
    }

    fn steady(&self, on: MachineId) -> bool {
        self.since(on).is_some_and(|since| since + STEADY <= NOW)
    }

    /// Each move of a helper to a machine with at least `gap` helpers less, whatever rule it
    /// breaks. It looks at everything.
    fn moves(&self, gap: usize) -> impl Iterator<Item = Move> + '_ {
        let counts = self.all_counts();
        let tasks = self.journals.values().flat_map(|one| {
            let helpers = one.tasks.iter().filter(|(role, _)| is_helper(*role));
            helpers.map(|(role, from)| (one.journal, *role, *from))
        });
        tasks.flat_map(move |(journal, role, from)| {
            let lighter = |to: &&MachineId| counts[&from] >= counts[*to] + gap;
            let less: Vec<MachineId> = self.machines.keys().filter(lighter).copied().collect();
            less.into_iter().map(move |to| Move::Task {
                journal,
                role,
                from,
                to,
            })
        })
    }

    /// Whether one move that the rules allow makes the cell more even.
    fn one_move_helps(&self) -> bool {
        let seen = self.snapshot();
        self.moves(2).any(|one| self.breaks(&seen, &one).is_none())
    }

    /// Does `one`, which gives `after`.
    fn take(&mut self, one: &Move, after: &Snapshot) {
        match one {
            Move::Task {
                journal,
                role,
                from,
                to,
            } => {
                let journal = self.journals.get_mut(journal).expect("a journal");
                let mut tasks = journal.tasks.iter_mut();
                let task = tasks.find(|task| **task == (*role, *from));
                task.expect("the task is there").1 = *to;
            }
            // `journal_breaks` judged its places.
            Move::Journal { journal, .. } => {
                let next = after.journals[journal].clone();
                self.journals.insert(*journal, next);
            }
        }
    }
}

impl From<&Snapshot> for Described {
    fn from(seen: &Snapshot) -> Self {
        Self {
            machines: seen.machines.clone(),
            journals: seen.journals.clone(),
        }
    }
}

/// What a run did.
#[derive(Debug, Default)]
struct Run {
    moves: Vec<Move>,
    /// The most moves of one task.
    of_one_task: usize,
    /// The most machines and tasks that one call looked at.
    looks: usize,
    /// The moves of a journal that made the cell more even, without the first one of each
    /// journal.
    again: usize,
}

/// The sum of the squares of the counts of stores.
fn squares(cell: &Snapshot) -> usize {
    cell.stores.values().map(|count| count * count).sum()
}

/// Runs `balancer` on `cell` until it has no move. The error is the first rule that a
/// move breaks. A run ends:
///
/// - No helper comes back to a machine that it left.
/// - A journal goes home one time at most ([`Described::at_home`]). Each other move of a
///   journal makes the sum of the squares of the counts of stores smaller. Both follow from
///   the rules of [`Described::journal_breaks`], so no balancer that keeps these rules
///   breaks them.
fn run_to_rest(balancer: &impl Balancer, cell: &mut Described) -> Result<Run, &'static str> {
    let mut seen = cell.snapshot();
    let (mut run, mut left) = (Run::default(), BTreeMap::new());
    let (mut evened, mut mended) = (BTreeSet::new(), BTreeSet::new());
    loop {
        seen.looks.set(0);
        let next = balancer.next(&seen);
        run.looks = run.looks.max(seen.looks.get());
        if balancer.next(&seen) != next {
            return Err(NOT_PURE);
        }
        let Some(one) = next else {
            // The index that `after` keeps is the one of a new snapshot.
            seen.looks.set(0);
            assert_eq!(seen, cell.snapshot());
            return Ok(run);
        };
        if let Some(rule) = cell.breaks(&seen, &one) {
            return Err(rule);
        }
        match &one {
            Move::Task {
                journal,
                role,
                from,
                to,
            } => {
                let left: &mut BTreeSet<MachineId> = left.entry((*journal, *role)).or_default();
                if left.contains(to) {
                    return Err(COMES_BACK);
                }
                left.insert(*from);
                run.of_one_task = run.of_one_task.max(left.len());
            }
            Move::Journal { journal, .. } => {
                if cell.at_home(&seen, &cell.journals[journal]) {
                    run.again += usize::from(!evened.insert(*journal));
                    let before = squares(&seen);
                    let mut after = seen.clone();
                    after.after(&one);
                    if squares(&after) >= before {
                        return Err(NOT_LESS);
                    }
                } else if !mended.insert(*journal) {
                    return Err(BAD_AGAIN);
                }
            }
        }
        seen.after(&one);
        cell.take(&one, &seen);
        run.moves.push(one);
    }
}

/// The numbers of one random cell (`SplitMix64`).
struct Draw(u64);

impl Draw {
    /// A number below `end`.
    fn below(&mut self, end: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        usize::try_from(z % end as u64).expect("small")
    }

    /// `count` different machines of 1 to `end`.
    fn machines(&mut self, count: usize, end: usize) -> Vec<usize> {
        let mut left: Vec<usize> = (1..=end).collect();
        let mut take = || left.swap_remove(self.below(left.len()));
        (0..count).map(|_| take()).collect()
    }
}

/// A random cell of 3 to 14 machines and up to 24 journals. Its tasks are on the first
/// machines only, so the last ones are empty. With `faults`, machines are silent or came back
/// a short time ago, and journals heal.
fn random_cell(seed: u64, faults: bool) -> Described {
    let mut draw = Draw(seed);
    let count = 3 + draw.below(12);
    let used = 3 + draw.below(count - 2);
    let mut cell = Described::of(count);
    let heals = draw.below(4);
    for id in 1..=count {
        match draw.below(6) {
            0 if faults => cell.join([id], None),
            1 if faults => {
                let since = Duration::from_secs(1 + draw.below(59) as u64);
                cell.join([id], NOW.checked_sub(STEADY).map(|at| at + since));
            }
            _ => {}
        }
    }
    for n in 0..draw.below(25) {
        let mut tasks = Vec::new();
        for role in HELPERS {
            let count = 1 + draw.below(3);
            let on = draw.machines(count, used).into_iter();
            tasks.extend(on.enumerate().map(|(index, on)| (role(index), on)));
        }
        let on = draw.machines(3, used).into_iter().zip(0..);
        tasks.extend(on.map(|(on, id)| (Role::Node(NodeId(100 + id)), on)));
        cell.book(n, !faults || draw.below(4) >= heals, tasks);
    }
    cell
}

const SEEDS: std::ops::Range<u64> = 0..2000;

#[test]
fn a_cell_of_one_petabyte_fills_thirty_new_machines() {
    // 100 000 journals of 10 GB each. No balancer reads the bytes, so no number has them.
    let (machines, journals) = (300, 100_000);
    let mut cell = Described::of(machines);
    for n in 0..journals {
        let on = |task: usize| 1 + (n * 12 + task) % machines;
        let helpers = HELPERS.into_iter().enumerate();
        let helpers = helpers.flat_map(|(kind, role)| {
            (0..3).map(move |index| (role(index), kind * 3 + index)) // three of each role
        });
        let mut tasks: Vec<_> = helpers.map(|(role, task)| (role, on(task))).collect();
        tasks.extend((0..6).map(|id| (Role::Node(NodeId(100 + id as u64)), on(id))));
        tasks.extend((0..5).map(|id| (Role::Matchmaker(MatchmakerId(id as u64)), on(id))));
        tasks.extend((0..3).map(|index| (Role::Replica(index), on(index))));
        cell.book(n, true, tasks);
    }
    cell.join(machines + 1..=machines + 30, Some(Duration::ZERO));
    let fewest = cell.fewest_moves();

    let run = run_to_rest(&EvenHelpers::default(), &mut cell).expect("no rule broken");

    assert!(cell.spread() <= 1, "{:?}", cell.counts());
    assert!(fewest > 100_000, "{fewest}");
    assert!(run.moves.len() * 10 <= fewest * 11, "{}", run.moves.len());
    assert_eq!(run.of_one_task, 1);
    // The last call finds no move: it looks at each machine two times, to give and to take.
    // No other call looks at more. The cell has 2.6 million tasks.
    let limit = 2 * cell.machines.len();
    assert!(run.looks <= limit, "{} looks", run.looks);
}

#[test]
fn the_cell_of_the_playground_ends_even() {
    // Two journals, whose helpers are on the machines 1, 2, 4 and 5: each role has three.
    let mut cell = Described::of(7);
    for (n, without) in [(1, [1, 1, 2, 5]), (2, [1, 2, 4, 5])] {
        let mut tasks = Vec::new();
        for (role, without) in HELPERS.into_iter().zip(without) {
            let on = [1, 2, 4, 5].into_iter().filter(|on| *on != without);
            tasks.extend(on.enumerate().map(|(index, on)| (role(index), on)));
        }
        cell.book(n, true, tasks);
    }
    let counts = |cell: &Described| cell.counts().into_values().collect::<Vec<_>>();
    assert_eq!(counts(&cell), [5, 6, 0, 7, 6, 0, 0]);

    let run = run_to_rest(&EvenHelpers::default(), &mut cell).expect("no rule broken");

    let first = Move::Task {
        journal: key(1),
        role: Role::Controller(NodeId(1)),
        from: machine(4),
        to: machine(3),
    };
    assert_eq!(run.moves[0], first);
    assert_eq!(run.moves.len(), 9);
    assert!(counts(&cell).iter().all(|count| [3, 4].contains(count)));
}

#[test]
fn every_whole_cell_ends_even_with_the_fewest_moves() {
    for seed in SEEDS {
        let mut cell = random_cell(seed, false);
        let fewest = cell.fewest_moves();
        let run = run_to_rest(&EvenHelpers::default(), &mut cell);
        let run = run.unwrap_or_else(|rule| panic!("seed {seed}: {rule}"));
        assert!(cell.spread() <= 1, "seed {seed}: {:?}", cell.counts());
        assert_eq!(run.moves.len(), fewest, "seed {seed}");
        assert!(run.of_one_task <= 1, "seed {seed}");
    }
}

fn is_of_a_helper(one: &Move) -> bool {
    matches!(one, Move::Task { role, .. } if is_helper(*role))
}

#[test]
fn a_cell_with_faults_ends_when_no_move_makes_it_more_even() {
    for seed in SEEDS {
        let mut cell = random_cell(seed, true);
        let run = run_to_rest(&EvenHelpers::default(), &mut cell);
        let run = run.unwrap_or_else(|rule| panic!("seed {seed}: {rule}"));
        assert!(run.moves.iter().all(is_of_a_helper), "seed {seed}");
        assert!(!cell.one_move_helps(), "seed {seed}: {cell:?}");
    }
}

/// A cell of three machines. Machine 1 has two batchers more than the machines 2 and 3.
fn small(whole: [bool; 2]) -> Described {
    let mut cell = Described::of(3);
    for (n, whole) in whole.into_iter().enumerate() {
        cell.book(n, whole, vec![(Role::Batcher(0), 1)]);
    }
    cell
}

fn next(cell: &Described) -> Option<(JournalKey, MachineId)> {
    let next = EvenHelpers::default().next(&cell.snapshot());
    next.map(|one| match one {
        Move::Task { journal, to, .. } => (journal, to),
        Move::Journal { .. } => panic!("not a helper: {one:?}"),
    })
}

#[test]
fn an_even_cell_gets_no_move() {
    assert_eq!(next(&Described::default()), None);
    let mut cell = small([true, true]);
    assert_eq!(next(&cell), Some((key(0), machine(2))));
    cell.book(2, true, vec![(Role::Batcher(0), 2)]);
    cell.book(3, true, vec![(Role::Batcher(0), 3)]);
    // The gap is 1.
    assert_eq!(next(&cell), None);
}

#[test]
fn a_task_with_a_store_does_not_count() {
    let mut cell = small([true, false]);
    let stores = [
        Role::Node(NodeId(1)),
        Role::Matchmaker(MatchmakerId(2)),
        Role::Replica(0),
    ];
    cell.book(1, true, stores.map(|role| (role, 1)).to_vec());
    assert_eq!(next(&cell), None);
}

#[test]
fn a_journal_that_heals_keeps_its_places() {
    assert_eq!(next(&small([false, true])), Some((key(1), machine(2))));
    assert_eq!(next(&small([false, false])), None);
}

#[test]
fn a_machine_takes_a_helper_after_the_whole_window() {
    let mut cell = small([true, true]);
    let since = NOW.checked_sub(STEADY).expect("late");
    cell.join([2], None);
    assert_eq!(next(&cell), Some((key(0), machine(3))));
    cell.join([3], Some(since + Duration::from_nanos(1)));
    assert_eq!(next(&cell), None);
    cell.join([3], Some(since));
    assert_eq!(next(&cell), Some((key(0), machine(3))));
}

#[test]
fn a_silent_machine_gives_nothing() {
    let mut cell = small([true, true]);
    cell.join([1], None);
    assert_eq!(next(&cell), None);
    // One that came back a moment ago gives.
    cell.join([1], Some(NOW));
    assert_eq!(next(&cell), Some((key(0), machine(2))));
}

#[test]
fn a_giver_with_nothing_to_give_does_not_stop_the_others() {
    let mut cell = Described::of(3);
    for n in 0..4 {
        cell.book(n, false, vec![(Role::Batcher(0), 1)]);
    }
    for n in 4..7 {
        cell.book(n, true, vec![(Role::Batcher(0), 2)]);
    }
    assert_eq!(next(&cell), Some((key(4), machine(3))));
}

/// The first move of a helper that closes a gap of `gap`, by a look at everything. It does
/// not know the rule `ignores`.
struct Broken {
    gap: usize,
    ignores: Option<&'static str>,
}

impl Balancer for Broken {
    fn next(&self, seen: &Snapshot) -> Option<Move> {
        let cell = Described::from(seen);
        let good = |one: &Move| {
            cell.breaks(seen, one)
                .is_none_or(|rule| Some(rule) == self.ignores)
        };
        cell.moves(self.gap).find(good)
    }
}

/// The rules that `balancer` breaks on some random cell.
fn broken_rules(balancer: &impl Balancer) -> BTreeSet<&'static str> {
    let cells = (0..200).map(|seed| random_cell(seed, true));
    let runs = cells.map(|mut cell| run_to_rest(balancer, &mut cell));
    runs.filter_map(Result::err).collect()
}

#[test]
fn a_balancer_that_breaks_a_rule_turns_red() {
    for rule in [HEALS, SILENT, NOT_STEADY, SAME_ROLE] {
        let found = broken_rules(&Broken {
            gap: 2,
            ignores: Some(rule),
        });
        assert!(found.contains(rule), "{found:?}");
    }
}

#[test]
fn a_balancer_with_a_gap_of_one_turns_red() {
    let gap_of_one = Broken {
        gap: 1,
        ignores: None,
    };
    assert!(broken_rules(&gap_of_one).contains(COMES_BACK));
}

#[test]
fn a_balancer_that_remembers_turns_red() {
    struct Alternates(std::cell::Cell<bool>);
    impl Balancer for Alternates {
        fn next(&self, cell: &Snapshot) -> Option<Move> {
            let speaks = !self.0.replace(!self.0.get());
            EvenHelpers::default().next(cell).filter(|_| speaks)
        }
    }
    let found = broken_rules(&Alternates(std::cell::Cell::new(false)));
    assert_eq!(found, BTreeSet::from([NOT_PURE]));
}

#[test]
fn a_balancer_that_stops_early_turns_red() {
    struct Lazy;
    impl Balancer for Lazy {
        fn next(&self, _: &Snapshot) -> Option<Move> {
            None
        }
    }
    let mut cell = small([true, true]);
    run_to_rest(&Lazy, &mut cell).expect("no rule broken");
    assert!(cell.one_move_helps());
}

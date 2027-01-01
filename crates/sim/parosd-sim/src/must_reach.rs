//! What the runs of the cell must reach: each rare case that a campaign counts,
//! and that a green run does not show by itself.
//!
//! A test of `tests/campaigns.rs` waits for the counts of its own level. A night
//! (`.github/workflows/journal-sim-nightly.yml`) runs many more seeds, and
//! `cell judge` reads the reports of all its runs: a night where no seed reached
//! one of these counts is red. No entry is optional. A count that no seed
//! reaches gets a move of the walk.

use journal_sim::level::Level;
use moonpool_sim::SeedReach;

use crate::MACHINES;
use crate::creator::TENANT_UNDER_FAULTS;
use crate::guest;
use crate::large_files::LARGE_FILE;
use crate::line::{BEFORE_IT_SERVES, IN_A_ROW, WHILE_IT_SERVES};
use crate::load::{IDLE, NO_WINDOW, OF_A_WINDOW, OF_THE_CPU, OF_THE_SPACE};
use crate::neighbour;
use crate::newer;
use crate::numbers::{OF_A_CELL, OF_A_LIFE, OF_A_WAIT, OF_THE_JOURNALS};
use crate::program::DONE_UNDER_FAULTS;
use crate::record::{
    EVENS_OUT, FORMER_MATCHMAKER, FORMER_NODE, FORMER_STORE, MATCHMAKER_TAKEN_OUT, MOVED,
    NEW_STOPS, ONE_REPLICA, TAKEN_OUT, TWO_REPLICAS,
};
use crate::seats::NEW_SPARE;
use crate::status::OF_A_STUCK_JOURNAL;
use crate::whole::Part;

/// What every level must do.
const ALWAYS: [&str; 65] = [
    "journal created after the faults",
    "chain: a client lost its place",
    "chain: a client left in a write",
    "chain: a write with no answer was there",
    "chain: a write with no answer was not there",
    "chain: range read",
    "chain: truncate",
    "open: two appends at one time",
    "open: an append with no answer settled",
    "open: an append refused by a claim",
    "open: an append after a release",
    "open: released by another client",
    "open: a claim ended by another client",
    "open: range read",
    "open: a client left and released nothing",
    "cell formed",
    "journal created",
    "task of a created journal",
    "created journal opened by name",
    "two tenants use one name",
    "two namespaces of one tenant use one name",
    "control write",
    EVENS_OUT,
    "election write",
    "whole read",
    "two inits at the same time",
    "truncate",
    "late call of an old controller",
    "holder of the turn refused by a late call",
    "controller gave its turn up",
    "create during a takeover",
    "create sent again after a lost answer",
    "create sent again by a client that left",
    "created journal read by name after the faults",
    "health showed a machine that is down",
    "health showed a whole cell",
    "status showed a machine that is down",
    "status showed a whole cell",
    "status with no controller",
    "status of a journal short of a role after the faults",
    "status of a claimed journal",
    "status of a journal that everyone writes",
    "status of a namespace",
    "status of a namespace beside a journal of its tenant",
    "status of a tenant",
    "status of a journal",
    "late register of a lost machine",
    "control journal truncated",
    "read starts at a checkpoint",
    "creation while the truncate waits",
    "every machine keeps the namespaces apart",
    "every machine keeps two namespaces of one tenant apart",
    guest::AFTER,
    Part::Controller.line(),
    Part::Journals.line(),
    Part::Creation.line(),
    Part::Records.line(),
    Part::State.line(),
    Part::Health.line(),
    OF_A_CELL,
    OF_THE_JOURNALS,
    OF_A_WINDOW,
    NO_WINDOW,
    IDLE,
    newer::STOPPED,
];

/// What `status` must say of a journal with a member that is down, in a cell of
/// `machines` machines: while the faults run, and after them. With four, a
/// journal has no spare node.
fn with_a_member_down(machines: usize) -> [&'static str; 2] {
    if machines == 4 {
        [
            "status of a journal that cannot heal",
            "status of a journal that cannot heal after the faults",
        ]
    } else {
        [
            "status of a healing journal",
            "status of a healing journal after the faults",
        ]
    }
}

/// What some level must do too, in a cell of `machines` machines.
struct Wanted {
    level: Level,
    machines: usize,
    counts: &'static [&'static str],
}

const WANTED: [Wanted; 13] = [
    // A cell with more machines than a journal has nodes.
    Wanted {
        level: Level::Calm,
        machines: 8,
        counts: &[
            NEW_SPARE,
            TAKEN_OUT,
            FORMER_NODE,
            MATCHMAKER_TAKEN_OUT,
            FORMER_MATCHMAKER,
        ],
    },
    // A disk has a size only while the faults run, and a controller seldom hears every
    // machine then at the other levels.
    Wanted {
        level: Level::Calm,
        machines: MACHINES,
        counts: &[OF_THE_SPACE, FORMER_STORE, ONE_REPLICA, NEW_STOPS],
    },
    Wanted {
        level: Level::Calm,
        machines: MACHINES,
        counts: &[
            "init stopped in the middle",
            "init on a formed cell",
            "reign goes on in the same term",
            "takeover that outlives its lease",
            "read of a controller with no answer",
            "read that outlives the lease",
            "late register refused while faults ran",
            "machine fails to read a new journal that a client opens",
            "creation landed with no answer",
        ],
    },
    Wanted {
        level: Level::Reboot,
        machines: MACHINES,
        counts: &[
            DONE_UNDER_FAULTS,
            "whole cell restarted",
            "controller stopped before its answer",
            "controller stopped before it wrote a new journal",
            "controller stopped after a write that it owes an answer for",
            "controller stopped after a checkpoint",
            "chain: write with no controller",
            "journal created while the faults run",
            "namespace with no journal asked for one",
            guest::UNDER_FAULTS,
            "truncate to the checkpoint of another controller",
        ],
    },
    Wanted {
        level: Level::Messages,
        machines: MACHINES,
        counts: &[
            "init stopped in the middle",
            "machine fails to read a new journal that a client opens",
        ],
    },
    Wanted {
        level: Level::Cuts,
        machines: MACHINES,
        counts: &[
            "init stopped in the middle",
            "takeover that outlives its lease",
            "read of a controller with no answer",
            "machine fails to read a new journal that a client opens",
        ],
    },
    Wanted {
        level: Level::LongDown,
        machines: MACHINES,
        counts: &[
            DONE_UNDER_FAULTS,
            "init gave up",
            "init on a formed cell gave up",
            "status in a move",
            "machine gone for good",
        ],
    },
    Wanted {
        level: Level::Wipe,
        machines: MACHINES,
        counts: &[
            "machine lost its disk",
            "journal got the seats of a lost machine",
            "empty machine ran a task of the machine before it",
            "lost node answers",
            "lost node of a created journal answers",
            "lost matchmaker answers",
            "journals went on without one machine",
            "journals went on without two machines",
            "health of a machine that did not register",
            "status showed a machine that did not register",
            "health showed a replaced machine and one that is down",
            "status showed a replaced machine and one that is down",
            "machine registered",
            "machine with a new id starts at a checkpoint",
            "one more machine held down after the journals healed",
            "late register refused while faults ran",
            "machine with a matchmaker in force held down",
            "cell settled with its machine back",
            MOVED,
            "register of a machine that left before its new id",
        ],
    },
    Wanted {
        level: Level::Wipe,
        machines: 6,
        counts: &[
            TWO_REPLICAS,
            "machine lost its disk",
            "journals went on without two machines",
            "one more machine held down after the journals healed",
            "journal took a write while two machines with its proxy leaders were away",
            "health showed a replaced machine and one that is down",
            "status showed a replaced machine and one that is down",
            "machine registered",
        ],
    },
    Wanted {
        level: Level::Top,
        machines: 4,
        counts: &[
            "machine asked for a restart",
            "status with no answer",
            "journal went on short of a node",
            OF_A_WAIT,
            OF_A_STUCK_JOURNAL,
            "machine with a matchmaker in force held down",
            "cell settled with its machine back",
            MOVED,
            "too few machines for a new journal",
            "journal created when machines came back",
        ],
    },
    Wanted {
        level: Level::TornWrite,
        machines: MACHINES,
        counts: &["machine asked for a restart"],
    },
    Wanted {
        level: Level::Rot,
        machines: MACHINES,
        counts: &[
            "machine lost its disk",
            "node store refused on damage",
            "lost node found no store",
            "machine came back without the store of a node",
            "machine came back without the store of a matchmaker",
            "machine came back without the store of a replica",
            "replica store refused on damage",
            "lost replica starts empty",
            "lost replica holds again what it reported",
            "status with a lost store on a machine that answers",
        ],
    },
    Wanted {
        level: Level::Top,
        machines: MACHINES,
        counts: &[
            "machine asked for a restart",
            "status with no answer",
            OF_THE_CPU,
        ],
    },
];

/// What the faults in waves must do at each level, with the aimed seeds beside the
/// ones that have every fault: a wave took the turn from a controller that
/// served when it began, and a cell, maybe of another seed, answered a creation
/// in a later wave.
const WAVES: [&str; 2] = [
    "faults take the turn from a controller that served",
    "creation answered in a later wave",
];

/// What the runs at `level` with the faults in waves must do.
#[must_use]
pub fn waves(level: Level) -> Vec<&'static str> {
    let mut must = WAVES.to_vec();
    if level == Level::Top {
        must.push("register of a replaced machine");
    }
    must
}

/// What the runs that replace every first machine must do.
pub const REPLACES: [&str; 14] = [
    "journal got the seats of a lost machine",
    "first member of the control journal lost its disk",
    "control journal lost more machines than its first spares",
    "created journal lost more machines than its first spares",
    "controller stopped after it gave seats",
    "machine of the controller lost its disk",
    "register of a replaced machine",
    "journal opened at its newest description",
    "whole cell restarted with no first machine",
    "journal asked for just after a machine lost its disk",
    "init found a cell that healed",
    "init said ready after a lost disk",
    "two machines lost at one address",
    "machine crashed while a journal healed",
];

/// What the runs at `level` must do in a cell of `machines` machines. A calm level
/// has no faults, so a member is down only after them.
#[must_use]
pub fn of(level: Level, machines: usize) -> Vec<&'static str> {
    let [under_faults, after] = with_a_member_down(machines);
    let mut must = [&ALWAYS[..], &[after]].concat();
    if level != Level::Calm {
        must.extend([
            under_faults,
            "chain: write while the faults run",
            "open: append while the faults run",
        ]);
        must.push(TENANT_UNDER_FAULTS);
        must.push(OF_A_LIFE);
    }
    let own = WANTED
        .iter()
        .filter(|one| one.level == level && one.machines == machines);
    must.extend(own.flat_map(|one| one.counts));
    must
}

/// What a night must do at some level. One seed in eight has every attack of
/// `src/line.rs`, and a truncate while faults run needs a checkpoint. The three
/// counts of `src/line.rs` say that its attacks strike at each moment.
const NIGHT: [&str; 5] = [
    BEFORE_IT_SERVES,
    WHILE_IT_SERVES,
    IN_A_ROW,
    "seed with every attack on the controller",
    "truncate with no answer while faults ran",
];

/// The last line of a report. A run that was cut does not have it.
pub(crate) const END: &str = "end of the report";

/// How many seeds of a night reached each count that the night must reach, 0 when
/// none did: the night fails on such a count. `reports` holds the name and the
/// text of each run ([`crate::campaign::Report::text`]).
///
/// # Errors
///
/// It names each report that does not end with its last line, or that does not say
/// how many seeds ran: the run was cut.
pub fn seeds_of(reports: &[(String, String)]) -> Result<SeedReach, String> {
    let mut night = SeedReach::default();
    let mut cut = Vec::new();
    for (name, text) in reports {
        match reach(text) {
            Some(reach) => night.absorb(&reach),
            None => cut.push(name.as_str()),
        }
    }
    if !cut.is_empty() {
        return Err(format!("a run did not end: {}", cut.join(", ")));
    }
    let levels = WANTED.iter().flat_map(|one| of(one.level, one.machines));
    let runs = levels.chain(waves(Level::Top)).chain(REPLACES);
    let must = runs.chain(neighbour::MUST).chain(NIGHT);
    let must = must.chain([LARGE_FILE]);
    let sites = must.map(|what| (what.to_owned(), night.of(what)));
    Ok(SeedReach {
        seeds: night.seeds,
        sites: sites.collect(),
    })
}

/// The seeds of the report `text`, and how many did each count. `None` when the
/// report has no end.
fn reach(text: &str) -> Option<SeedReach> {
    if text.lines().last() != Some(END) {
        return None;
    }
    Some(SeedReach {
        seeds: text.lines().find_map(ran)?,
        sites: text.lines().filter_map(count).collect(),
    })
}

/// The seeds that ran, on the line `<level>: <seeds> seeds, <red> red` of a report.
fn ran(line: &str) -> Option<u64> {
    let (_, seeds) = line.split_once(": ")?;
    let (ran, red) = seeds.strip_suffix(" red")?.split_once(" seeds, ")?;
    red.parse::<u64>().ok()?;
    ran.parse().ok()
}

/// The line of a report that says that `seeds` seeds did `what`, `times` times in
/// all.
pub(crate) fn line(what: &str, times: u64, seeds: u64) -> String {
    format!("  {times:>6} times, {seeds:>4} seeds: {what}")
}

/// The name of the count on a [`line`] of a report, and its seeds.
fn count(line: &str) -> Option<(String, u64)> {
    let (numbers, what) = line.split_once(" seeds: ")?;
    let (times, seeds) = numbers.split_once(" times, ")?;
    times.trim().parse::<u64>().ok()?;
    Some((what.to_owned(), seeds.trim().parse().ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A run of 9 seeds, where 2 seeds did each of `counts`, 5 times in all.
    fn report(counts: impl Iterator<Item = &'static str>) -> (String, String) {
        let lines = counts.map(|one| line(one, 5, 2));
        let lines: Vec<_> = ["calm: 9 seeds, 0 red".to_owned()]
            .into_iter()
            .chain(lines)
            .chain([END.to_owned()])
            .collect();
        ("a run".to_owned(), lines.join("\n"))
    }

    #[test]
    fn a_night_that_misses_one_count_names_it() {
        let levels = WANTED.iter().flat_map(|one| of(one.level, one.machines));
        let all = levels.chain(WAVES).chain(NIGHT);
        let all: Vec<_> = all.chain(neighbour::MUST).chain([LARGE_FILE]).collect();
        let missed = "whole cell restarted with no first machine";
        let rest = REPLACES.into_iter().filter(|one| *one != missed);
        let mut night = vec![report(all.into_iter()), report(rest)];
        let judged = seeds_of(&night).expect("whole reports");
        let zero = judged.sites.iter().filter(|(_, seeds)| **seeds == 0);
        assert_eq!(zero.map(|(what, _)| what).collect::<Vec<_>>(), [missed]);
        night.push(report([missed].into_iter()));
        let judged = seeds_of(&night).expect("whole reports");
        assert_eq!((judged.seeds, judged.of(missed)), (27, 2));
        assert!(judged.sites.values().all(|seeds| *seeds > 0));
    }

    #[test]
    fn a_run_that_was_cut_is_an_error_that_names_it() {
        let whole = report(WAVES.into_iter());
        let among_the_counts = whole.1.replace(END, "");
        let empty = ("wipe.log".to_owned(), String::new());
        let cut = ("rot.log".to_owned(), among_the_counts);
        let no_seeds = whole.1.replace("calm: 9 seeds, 0 red", "");
        let headless = ("top.log".to_owned(), no_seeds);
        let judged = seeds_of(&[whole, empty, cut, headless]);
        assert_eq!(
            judged,
            Err("a run did not end: wipe.log, rot.log, top.log".to_owned())
        );
    }
}

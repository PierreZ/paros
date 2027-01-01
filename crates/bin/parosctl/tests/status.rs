//! Each rule of `parosctl <thing> status`, from facts made by hand, and the text and
//! the JSON of each level.
//!
//! The cell has five machines, `10.0.0.1` to `10.0.0.5`, machine 2 is the
//! controller, and every test starts from the same facts: all is well.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::ops::RangeInclusive;
use std::time::Duration;

use paros_client::{
    ClientError, Description, InitError, MachineId, NamespaceName, NamespacePath, Seq, TenantId,
    TenantName, WriteLimits,
};
use paros_consensus::journal::JournalId;
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId, MatchmakerSet};
use paros_consensus::{Ballot, NodeId};
use paros_control::cell::{
    Booking, Cell, CellId, CellIds, Command, Decided, IndexRole, IndexSeat, Load, Plan, Room,
    Seats, Shape, Task, UniverseId,
};
use paros_journal::config::Role;
use paros_journal::task::Kind;
use paros_journal::wire::Members;
use paros_protocol::Health;
use paros_replicated_state_machine::StateMachine as _;
use parosctl::status::{
    Asked, Controller, ControllerFact, Duty, Facts, Healing, IssueName, JournalFact, JournalLine,
    JournalState, MachineFact, MachineState, NamespaceFact, Report, Subject, cell, report, view,
};
use parosctl::{CellReach, CommandError, JournalPath, Level};
use serde_json::{Value as Json, json};

fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, n], 4500))
}

/// The levels of a cell and of the node `n`: which nodes to ask changes no text.
fn of_cell() -> Level {
    Level::Cell(CellReach::default())
}

fn of_node(n: u8) -> Level {
    Level::Node {
        node: socket(n),
        cell: CellReach::default(),
    }
}

fn id(n: u8) -> MachineId {
    MachineId(u64::from(n))
}

/// One task of each role with an index on each machine of `members`.
fn places(members: [u8; 4]) -> BTreeMap<IndexSeat, Vec<MachineId>> {
    let on = |seat: IndexSeat| members[seat.index as usize];
    let seats = Shape::CELL.index_seats();
    seats.map(|seat| (seat, vec![id(on(seat))])).collect()
}

/// The five machines.
fn first_cell() -> Cell {
    let ids = CellIds {
        universe: UniverseId(0x0A11),
        cell: CellId(0xCE),
        tenant: TenantId(1),
        control: JournalId(2),
        election: JournalId(3),
    };
    let machines = (1..=5).map(|n| (id(n), socket(n)));
    let plan = Plan::new(ids, machines, WriteLimits::DEFAULT).expect("a plan");
    Cell::formed(&plan)
}

/// `booking` with the addresses of the cell.
fn described(booking: &Booking) -> Description {
    first_cell().describe(booking)
}

/// A journal on a 2 x 2 grid: its nodes on `members`, its matchmakers on the
/// first three, and a spare of each on the others. The task on machine `n` is
/// node `n` and matchmaker `10 + n`.
fn journal(members: [u8; 4], spare: u8) -> JournalFact {
    let [first, second, third, fourth] = members;
    let three = [first, second, third];
    let node = |n: u8| (NodeId(u64::from(n)), id(n));
    let matchmaker = |n: u8| (MatchmakerId(10 + u64::from(n)), id(n));
    let booking = Booking {
        tenant: TenantId(1),
        journal: JournalId(9),
        shape: Shape::CELL,
        nodes: Seats {
            members: members.map(node).into(),
            spares: [node(spare)].into(),
            left: BTreeSet::new(),
            withdrawn: BTreeSet::new(),
        },
        matchmakers: Seats {
            members: three.map(matchmaker).into(),
            spares: [fourth, spare].map(matchmaker).into(),
            left: BTreeSet::new(),
            withdrawn: BTreeSet::new(),
        },
        controllers: three.map(|n| (NodeId(20 + u64::from(n)), id(n))).into(),
        places: places(members),
        withdrawals: 0,
    };
    let set = three.map(|n| matchmaker(n).0).to_vec();
    JournalFact {
        members: Some(Members {
            since: Ballot::default(),
            members: members.map(|n| node(n).0).to_vec(),
            pool: (1..=5).map(NodeId).collect(),
            moving: false,
            matchmakers: MatchmakerSet::new(MatchmakerGeneration::default(), set),
            addresses: BTreeMap::new(),
        }),
        description: Some(described(&booking)),
        silent: false,
        records: Some((0, 3)),
        claimed: Some(false),
        decided: three.map(|n| (id(n), decided(Kind::Steady, &[]))).into(),
        copied: (0..3).map(|index| (index, 40)).collect(),
    }
}

/// A controller that decides `kind` about the acceptors `nodes` since 90 seconds.
fn decided(kind: Kind, nodes: &[u64]) -> Decided {
    Decided {
        kind,
        nodes: nodes.iter().copied().map(NodeId).collect(),
        matchmakers: Vec::new(),
        silent: BTreeMap::new(),
        lasts: Duration::from_secs(90),
    }
}

fn tenant(name: &str) -> TenantName {
    TenantName::new(name).expect("a name")
}

fn path(name: &str) -> JournalPath {
    name.parse().expect("a name")
}

/// The load of machine `n`. Machine 3 knows nothing.
fn load(n: u8) -> Load {
    if n == 3 {
        return Load::default();
    }
    Load {
        process_cpu: Some(40 + u32::from(n)),
        run_loop: Some(30),
        machine_cpu: Some(105),
        disk_busy: Some(3),
        disk_active: Some(1),
        disk: Some(Room {
            free: 28_991_029_248,
            total: 270_553_174_016,
        }),
        process_memory: Some(81_000_000),
        memory: Some(Room {
            free: 15_100_000_000,
            total: 16_800_000_000,
        }),
    }
}

/// Everything answers.
fn well() -> Facts {
    let acme = BTreeMap::from([
        (path("acme/default/orders"), journal([1, 2, 3, 5], 4)),
        (path("acme/default/users"), journal([1, 4, 5, 2], 3)),
    ]);
    let bank = BTreeMap::from([(path("bank/default/ledger"), journal([2, 3, 5, 1], 4))]);
    let machine = |n| {
        let fact = MachineFact {
            socket: socket(n),
            in_service: true,
        };
        (id(n), fact)
    };
    Facts {
        cell: Some(CellId(0xCE)),
        universe: Some(UniverseId(0x0A11)),
        is_short: false,
        asked: (1..=5).map(|n| (socket(n), Asked::Is(id(n)))).collect(),
        machines: Some((1..=5).map(machine).collect()),
        controller: Some(ControllerFact {
            socket: socket(2),
            health: (1..=5).map(|n| (id(n), Health::Answers)).collect(),
            lost: BTreeSet::new(),
            load: (1..=5).map(|n| (id(n), load(n))).collect(),
        }),
        named: Controller::None,
        heard: BTreeMap::new(),
        control: journal([1, 2, 3, 5], 4),
        election: journal([1, 2, 3, 5], 4),
        tenants: Some(BTreeMap::from([
            (tenant("acme"), Some(acme)),
            (tenant("bank"), Some(bank)),
        ])),
        namespace: NamespaceFact::Unknown,
    }
}

/// Machine `n` died, and the controller knows it.
fn kill(facts: &mut Facts, n: u8) {
    facts.asked.insert(socket(n), Asked::Silent);
    set_health(facts, n, Health::Silent);
}

fn set_health(facts: &mut Facts, n: u8, health: Health) {
    let controller = facts.controller.as_mut().expect("a controller");
    controller.health.insert(id(n), health);
}

fn users(facts: &mut Facts) -> &mut JournalFact {
    let tenants = facts.tenants.as_mut().expect("the tenants");
    let acme = tenants.get_mut(&tenant("acme")).expect("acme");
    let journals = acme.as_mut().expect("its journals");
    journals
        .get_mut(&path("acme/default/users"))
        .expect("users")
}

fn users_now(facts: &mut Facts) -> &mut Members {
    users(facts).members.as_mut().expect("the members")
}

fn machine(report: &Report, n: u8) -> MachineState {
    let machines = report.machines.as_ref().expect("the machines");
    let mut at = machines.iter().filter(|line| line.socket == socket(n));
    at.next().expect("a machine").state
}

fn line<'a>(report: &'a Report, name: &str) -> &'a JournalLine {
    let mut lines = report.journals.iter();
    lines.find(|line| line.name == name).expect("a journal")
}

fn state(facts: &Facts, name: &str) -> JournalState {
    line(&report(facts), name).state
}

/// What `cell status` says of `facts`. The report, the first line and the JSON
/// agree on whether the cell is available.
fn answer(facts: &Facts) -> (String, Json) {
    let report = report(facts);
    let (viewed, available) = view(&of_cell(), facts).expect("an answer");
    let answer = cell(&report, viewed.json["records"].as_u64());
    assert_eq!((&viewed.text, &viewed.json), (&answer.text, &answer.json));
    assert_eq!(available, report.is_available());
    let starts = answer.text.starts_with("The cell is available");
    assert_eq!(starts, available, "{}", answer.text);
    // Not available is one of two: an outage, or nobody could say.
    assert_eq!(answer.json["available"] == true, available);
    let nobody = answer.text.starts_with("Nobody could say");
    assert_eq!(
        answer.json["available"].is_null(),
        nobody,
        "{}",
        answer.text
    );
    (answer.text, answer.json)
}

/// The value of a line of the sections.
fn value(facts: &Facts, title: &str) -> String {
    let (text, _) = answer(facts);
    let mut lines = text.lines().filter_map(|line| line.split_once(" - "));
    let line = lines.find(|(name, _)| name.trim() == title);
    line.expect("a line").1.to_owned()
}

/// Whether the cell is available, its state and its fault tolerance.
fn summary(facts: &Facts) -> (bool, String, String) {
    let (_, json) = answer(facts);
    let state = json["state"].as_str().expect("a state").to_owned();
    let available = json["available"] == true;
    (available, state, value(facts, "Fault tolerance"))
}

fn is(available: bool, state: &str, tolerance: &str) -> (bool, String, String) {
    (available, state.to_owned(), tolerance.to_owned())
}

/// The messages of the issues of `json`. Each issue has a name of the page, and the key
/// that its name asks for.
fn messages(json: &Json) -> Vec<String> {
    let issues = json["issues"].as_array().expect("the issues");
    let message = |issue: &Json| {
        let name = name_of(issue);
        let mut keys = vec!["message", "name"];
        match name.subject() {
            Subject::Cell => {}
            Subject::Node => keys.push("node"),
            Subject::Journals => keys.push("journals"),
        }
        keys.sort_unstable();
        let has = issue.as_object().expect("an object").keys();
        assert!(has.eq(keys), "{issue}");
        if let Some(journals) = issue.get("journals") {
            assert_ne!(*journals, json!([]), "{issue}");
        }
        issue["message"].as_str().expect("a message").to_owned()
    };
    issues.iter().map(message).collect()
}

fn name_of(issue: &Json) -> IssueName {
    let mut all = IssueName::ALL.iter();
    let name = all.find(|name| issue["name"] == name.word());
    *name.unwrap_or_else(|| panic!("no such name: {issue}"))
}

/// The lines between the first sentence and the sections.
fn issues(facts: &Facts) -> Vec<String> {
    let (text, json) = answer(facts);
    let mut parts = text.split("\n\n");
    let first = parts.next().expect("a sentence");
    let issues = parts.next().expect("more text");
    let issues: Vec<String> = if issues.starts_with("Configuration:") {
        Vec::new()
    } else {
        issues.lines().map(str::to_owned).collect()
    };
    assert_eq!(
        first.ends_with("has issues."),
        !issues.is_empty() && json["available"] == true
    );
    assert_eq!(messages(&json), issues);
    issues
}

/// The line of `cell status` that starts with `start`, after its spaces.
fn row(facts: &Facts, start: &str) -> String {
    let (text, _) = answer(facts);
    let mut rows = text.lines().map(str::trim_start);
    let row = rows.find(|line| line.starts_with(start));
    row.unwrap_or_else(|| panic!("no {start}: {text}"))
        .to_owned()
}

const SLOW: &str = "Some writes are slow: a replica or an unbatcher of 1 journal is down.";

/// `status` of `level` has the issue `name` after `change`, about the nodes or the
/// journals `about`.
fn gives(name: IssueName, level: &Level, about: &[&str], change: impl Fn(&mut Facts)) -> IssueName {
    let mut facts = well();
    change(&mut facts);
    let (answer, _) = view(level, &facts).expect("an answer");
    messages(&answer.json);
    let issues = answer.json["issues"].as_array().expect("the issues");
    let of_name = issues.iter().filter(|issue| name_of(issue) == name);
    let key = |issue: &Json| match name.subject() {
        Subject::Cell => json!([]),
        Subject::Node => json!([issue["node"]]),
        Subject::Journals => issue["journals"].clone(),
    };
    let said: Vec<Json> = of_name.map(key).collect();
    assert_eq!(said, [json!(about)], "{name:?}: {issues:?}");
    name
}

/// The names of the page about `subject`.
fn names_about(subject: Subject) -> Vec<IssueName> {
    let all = IssueName::ALL.iter().copied();
    all.filter(|name| name.subject() == subject).collect()
}

/// Another machine answers at the address of machine 4, which lost its disk.
fn replace_four(facts: &mut Facts) {
    facts.asked.insert(socket(4), Asked::Is(id(6)));
}

/// No leader of `users` answered.
fn silence_users(facts: &mut Facts) {
    let users = users(facts);
    users.members = None;
    users.silent = true;
}

const USERS: &str = "acme/default/users";

#[test]
fn each_issue_of_a_node_names_it() {
    let (cell, four) = (&of_cell(), &["10.0.0.4:4500"]);
    let names = [
        gives(IssueName::NodeDown, cell, four, |facts| kill(facts, 4)),
        gives(IssueName::NodeNew, cell, four, replace_four),
        gives(IssueName::NodeLostDisk, &users_level(), four, replace_four),
        gives(IssueName::NodeUnknown, cell, four, |facts| {
            facts.controller = None;
            facts.asked.insert(socket(4), Asked::Late);
        }),
        gives(IssueName::NodeNoAnswer, cell, four, |facts| {
            kill(facts, 4);
            facts.machines = None;
        }),
        gives(IssueName::NodeNotHeard, cell, four, |facts| {
            set_health(facts, 4, Health::Silent);
            facts.heard.insert(id(4), BTreeSet::new());
        }),
        gives(
            IssueName::NodeInOtherCell,
            cell,
            &["10.0.0.6:4500"],
            |facts| move_away(facts, 6),
        ),
        gives(IssueName::TasksLostStore, &users_level(), four, |facts| {
            lose(facts, Role::Node(NodeId(4)));
        }),
        gives(
            IssueName::ControllerDown,
            cell,
            &["10.0.0.2:4500"],
            |facts| {
                facts.controller = None;
                facts.named = Controller::Silent(socket(2));
            },
        ),
    ];
    assert_eq!(names.to_vec(), names_about(Subject::Node));
}

#[test]
fn each_issue_of_journals_names_all_of_them() {
    let (cell, users) = (&of_cell(), &[USERS]);
    let every = [
        "paros/cell-00000000000000ce/control",
        "paros/cell-00000000000000ce/election",
        "acme/default/orders",
        USERS,
        "bank/default/ledger",
    ];
    let others = every.into_iter().filter(|name| *name != USERS);
    let others: Vec<&str> = others.collect();
    let names = [
        // The other journals have no task on machine 4 but spares.
        gives(IssueName::JournalShort, cell, users, |facts| {
            users_now(facts).members = [1, 3, 5, 2].map(NodeId).to_vec();
            let set = [11, 13, 15].map(MatchmakerId).to_vec();
            users_now(facts).matchmakers = MatchmakerSet::new(MatchmakerGeneration::default(), set);
            kill(facts, 4);
        }),
        gives(IssueName::JournalHealing, cell, users, |facts| {
            kill(facts, 4);
        }),
        // The message names three of them.
        gives(IssueName::JournalStuck, cell, &every, |facts| {
            kill(facts, 3);
            kill(facts, 4);
        }),
        gives(IssueName::JournalUnavailable, cell, &every, |facts| {
            for index in 0..3 {
                lose(facts, Role::Replica(index));
            }
        }),
        gives(IssueName::JournalNoAnswer, cell, users, silence_users),
        gives(IssueName::JournalUnknown, cell, users, |facts| {
            users_now(facts).members[0] = NodeId(77);
        }),
        gives(IssueName::WritesSlow, cell, users, |facts| kill(facts, 4)),
        // The spare of `users` is on machine 3.
        gives(IssueName::NoSpareLeft, cell, &others, replace_four),
        gives(IssueName::RepairWaits, &users_level(), users, |facts| {
            let waits = decided(Kind::NoSpare, &[4]);
            self::users(facts).decided.insert(id(1), waits);
        }),
        gives(
            IssueName::RolesUnknown,
            &users_level(),
            users,
            silence_users,
        ),
    ];
    assert_eq!(names.to_vec(), names_about(Subject::Journals));
}

#[test]
fn each_issue_of_the_cell_has_its_name() {
    let cell = &of_cell();
    let names = [
        gives(IssueName::NoController, cell, &[], |facts| {
            facts.controller = None;
        }),
        gives(IssueName::ControllerUnknown, cell, &[], |facts| {
            facts.controller = None;
            facts.named = Controller::Unknown;
        }),
        gives(IssueName::CreateWaits, cell, &[], |facts| {
            kill(facts, 4);
            kill(facts, 5);
        }),
        gives(IssueName::NodesNotListed, cell, &[], |facts| {
            facts.machines = None;
        }),
        gives(IssueName::JournalsNotListed, cell, &[], |facts| {
            facts.tenants = None;
        }),
        gives(IssueName::CellHasIssues, &Level::Universe, &[], |facts| {
            kill(facts, 4);
        }),
    ];
    assert_eq!(names.to_vec(), names_about(Subject::Cell));
}

/// One thing that is wrong has the same name at each level that says it.
#[test]
fn an_issue_has_one_name_at_every_level() {
    let four = &["10.0.0.4:4500"];
    gives(IssueName::NodeDown, &users_level(), four, |facts| {
        kill(facts, 4);
    });
    gives(IssueName::NodeUnknown, &users_level(), four, |facts| {
        facts.controller = None;
        facts.asked.insert(socket(4), Asked::Late);
    });
    // Nobody has the address of machine 4 since it lost its disk.
    gives(IssueName::NodeLostDisk, &of_cell(), four, |facts| {
        let machines = facts.machines.as_mut().expect("the machines");
        machines.get_mut(&id(4)).expect("machine 4").in_service = false;
        facts.asked.remove(&socket(4));
    });
    gives(IssueName::NodeNotHeard, &of_node(4), four, |facts| {
        set_health(facts, 4, Health::Silent);
        facts.heard.insert(id(4), BTreeSet::new());
    });
    gives(
        IssueName::RolesUnknown,
        &of_node(4),
        &[USERS],
        silence_users,
    );
    gives(
        IssueName::JournalHealing,
        &users_level(),
        &[USERS],
        |facts| {
            users_now(facts).moving = true;
        },
    );
    gives(IssueName::JournalsNotListed, &of_node(4), &[], |facts| {
        facts.tenants = None;
    });
}

/// `ISSUES.md` has each name once, in the order of the code, with its key.
#[test]
fn the_page_of_the_issues_lists_each_name() {
    let page = include_str!("../ISSUES.md");
    let rows = page.lines().filter_map(|line| line.strip_prefix("| `"));
    let rows: Vec<(&str, &str)> = rows
        .map(|row| {
            let (name, rest) = row.split_once("` |").expect("a name");
            let (about, _) = rest.split_once('|').expect("a key");
            (name, about.trim())
        })
        .collect();
    let names = IssueName::ALL.iter().map(|name| {
        let key = match name.subject() {
            Subject::Cell => "",
            Subject::Node => "`node`",
            Subject::Journals => "`journals`",
        };
        (name.word(), key)
    });
    assert_eq!(rows, names.collect::<Vec<_>>());
}

#[test]
fn a_cell_with_one_dead_node() {
    let mut facts = well();
    kill(&mut facts, 4);
    let (text, json) = answer(&facts);
    let expected = "\
The cell is available, but has issues.

Node 10.0.0.4:4500 is DOWN. Start it again.
1 journal is healing: acme/default/users.
Some writes are slow: a replica or an unbatcher of 1 journal is down.

Configuration:
  Acceptors per journal  - 4 (grid 2 x 2)
  Replicas per journal   - 3
  Spares per journal     - up to 2

Cell:
  Id                     - 00000000000000ce
  Universe               - 0000000000000a11
  Nodes                  - 5 (1 DOWN)
  Controller             - 10.0.0.2:4500
  Fault tolerance        - 0 nodes

Data:
  Journal health         - HEALING: a spare takes the place of a member that is down or lost its disk
  Tenants                - 2, and paros
  Journals               - 3, and 2 of paros
  Records                - 9
  Fewest spares left     - 0

Node details:
  10.0.0.1:4500          (up; 5 journals; cpu 4%; disk <1%; 28.9 GB free)
  10.0.0.2:4500          (up; 5 journals; controller; cpu 4%; disk <1%; 28.9 GB free)
  10.0.0.3:4500          (up; 5 journals)
  10.0.0.4:4500          (DOWN; 5 journals)
  10.0.0.5:4500          (up; 5 journals; cpu 4%; disk <1%; 28.9 GB free)
";
    assert_eq!(text, expected);
    assert_eq!(json["state"], "healing");
    assert_eq!(json["cell"], "00000000000000ce");
    assert_eq!(json["universe"], "0000000000000a11");
    assert_eq!(json["can_lose_nodes"], 0);
    assert_eq!(json["controller"], "10.0.0.2:4500");
    let four = json!({
        "node": "10.0.0.4:4500", "state": "down", "heard_by_controller": false, "journals": 5,
        "load": {
            "is_old": true, "parosd_cpu_percent": 4.4, "parosd_run_loop_percent": 3.0,
            "machine_cpu_percent": 10.5, "disk_busy_percent": 0.3, "disk_operations": 1,
            "disk": {"free_bytes": 28_991_029_248_u64, "total_bytes": 270_553_174_016_u64},
            "parosd_memory_bytes": 81_000_000,
            "memory": {"free_bytes": 15_100_000_000_u64, "total_bytes": 16_800_000_000_u64},
        },
    });
    assert_eq!(json["nodes"][3], four);
    // Node 3 measured nothing, and that is no zero.
    let three = &json["nodes"][2]["load"];
    assert_eq!(three["is_old"], false);
    for name in ["parosd_cpu_percent", "disk_busy_percent", "disk", "memory"] {
        assert!(three[name].is_null(), "{three}");
    }
    let users = json!({
        "journal": "acme/default/users", "state": "healing", "can_lose_nodes": 0, "spares": 1,
        "reason": "a spare takes the place of a member that is down or lost its disk",
    });
    assert_eq!(json["journals"][3], users);
}

#[test]
fn the_other_levels_of_a_cell_with_one_dead_node() {
    let mut facts = well();
    kill(&mut facts, 4);
    let said = |level: &Level| view(level, &facts).expect("an answer");

    let (universe, available) = said(&Level::Universe);
    assert!(available);
    let expected = "\
The universe is available, but has issues.

The cell 00000000000000ce has issues: parosctl cell status

Universe:
  Id                     - 0000000000000a11
  Cells                  - 1
  Nodes                  - 5
  Tenants                - 2, and paros
  Journals               - 3
  Fault tolerance        - 0 nodes

Cell details:
  00000000000000ce       (healing; 4 of 5 nodes up; fault tolerance 0 nodes; at 10.0.0.2:4500)
";
    assert_eq!(universe.text, expected);
    assert_eq!(universe.json["cells"][0]["nodes_up"], 4);

    // The exit code of a level is about that level.
    let (node, available) = said(&of_node(4));
    assert!(!available);
    let expected = "\
Node 10.0.0.4:4500 is DOWN. Start it again.

Node:
  Address                - 10.0.0.4:4500
  State                  - DOWN
  Controls the cell      - no
  Journals               - 5

Load, when the controller last heard the node:
  CPU of parosd          - 4% of one core
  Run loop of parosd     - 3%
  CPU of the machine     - 10%
  Disk busy              - <1%
  Disk operations        - 1 at this time
  Disk space             - 28.9 GB free of 270 GB
  Memory of parosd       - 81.0 MB
  Memory of the machine  - 15.1 GB free of 16.8 GB

Role details:
  paros/cell-00000000000000ce/control  (spare acceptor; spare matchmaker)
  paros/cell-00000000000000ce/election (spare acceptor; spare matchmaker)
  acme/default/orders                  (spare acceptor; spare matchmaker)
  acme/default/users                   (acceptor; matchmaker; replica; proxy leader; batcher; unbatcher; controller)
  bank/default/ledger                  (spare acceptor; spare matchmaker)
";
    assert_eq!(node.text, expected);
    assert_eq!(node.json["state"], "down");
    assert!(said(&of_node(1)).1);

    let (acme, available) = said(&Level::Tenant {
        tenant: tenant("acme"),
    });
    assert!(available);
    let expected = "\
The tenant acme is available, but has issues.

1 journal is healing: acme/default/users.

Tenant:
  Journal health         - HEALING: a spare takes the place of a member that is down or lost its disk
  Journals               - 2
  Records                - 6
  Fault tolerance        - 0 nodes

Journal details:
  acme/default/orders    (healthy; 3 records; fault tolerance 1 node)
  acme/default/users     (healing; 3 records; fault tolerance 0 nodes)
";
    assert_eq!(acme.text, expected);
    assert_eq!(acme.json["journals"][1]["records"], 3);
}

fn users_level() -> Level {
    let journal = "acme/default/users".parse().expect("a path");
    Level::Journal { journal }
}

#[test]
fn the_status_of_a_journal_gives_the_nodes_of_each_role() {
    let mut facts = well();
    kill(&mut facts, 4);
    users(&mut facts).decided.remove(&id(4));
    let (users, available) = view(&users_level(), &facts).expect("an answer");
    assert!(available);
    let expected = "\
The journal acme/default/users is available, but has issues.

Node 10.0.0.4:4500 is DOWN: parosctl node status 10.0.0.4:4500

Journal:
  Health                 - HEALING: a spare takes the place of a member that is down or lost its disk
  Writer                 - everyone
  Records                - 3 (positions 0 to 2)
  Fault tolerance        - 0 nodes
  Spares left            - 1

Roles:
  Acceptors, grid row 1  - 10.0.0.1:4500, 10.0.0.2:4500
  Acceptors, grid row 2  - 10.0.0.4:4500 (DOWN), 10.0.0.5:4500
  Spare acceptors        - 10.0.0.3:4500
  Matchmakers            - 10.0.0.1:4500, 10.0.0.4:4500 (DOWN), 10.0.0.5:4500
  Spare matchmakers      - 10.0.0.2:4500, 10.0.0.3:4500
  Replicas               - 10.0.0.1:4500, 10.0.0.4:4500 (DOWN), 10.0.0.5:4500
  Proxy leaders          - 10.0.0.1:4500, 10.0.0.4:4500 (DOWN), 10.0.0.5:4500
  Batchers               - 10.0.0.1:4500, 10.0.0.4:4500 (DOWN), 10.0.0.5:4500
  Unbatchers             - 10.0.0.1:4500, 10.0.0.4:4500 (DOWN), 10.0.0.5:4500
  Controllers            - 10.0.0.1:4500, 10.0.0.4:4500 (DOWN), 10.0.0.5:4500

Controller details:
  10.0.0.1:4500          (has nothing to do)
  10.0.0.4:4500          (DOWN)
  10.0.0.5:4500          (has nothing to do)
";
    assert_eq!(users.text, expected);
    let roles = users.json["roles"].as_array().expect("the roles");
    let four = json!({
        "role": "acceptor", "node": "10.0.0.4:4500", "spare": false, "state": "down", "grid_row": 2,
        "log_percent": null,
    });
    assert!(roles.contains(&four), "{roles:?}");
    assert_eq!(users.json["next_position"], 3);
}

#[test]
fn the_status_of_a_journal_says_what_its_controllers_wait_for() {
    // Machine 4 holds a member of `users`, and machine 3 its one spare acceptor. The
    // controller on machine 5 gave no decision.
    let mut facts = well();
    kill(&mut facts, 4);
    kill(&mut facts, 3);
    let wait = decided(Kind::NoSpare, &[4]);
    users(&mut facts).decided = BTreeMap::from([(id(1), wait)]);
    let (said, _) = view(&users_level(), &facts).expect("an answer");
    let issue =
        "\nThe repair waits for a spare to replace the acceptor of 10.0.0.4:4500, for 90 s.\n";
    assert!(said.text.contains(issue), "{}", said.text);
    let details = "
Controller details:
  10.0.0.1:4500          (waits for a spare to replace the acceptor of 10.0.0.4:4500; for 90 s)
  10.0.0.4:4500          (DOWN)
  10.0.0.5:4500          (unknown)
";
    assert!(said.text.ends_with(details), "{}", said.text);
    assert!(said.has_unknown());
    let expected = json!([
        {
            "node": "10.0.0.1:4500", "state": "up", "decision": "no_spare", "waits": true,
            "acceptors": ["10.0.0.4:4500"], "matchmakers": [], "seconds": 90,
        },
        {
            "node": "10.0.0.4:4500", "state": "down", "decision": null, "waits": null,
            "acceptors": null, "matchmakers": null, "seconds": null,
        },
        {
            "node": "10.0.0.5:4500", "state": "up", "decision": null, "waits": null,
            "acceptors": null, "matchmakers": null, "seconds": null,
        },
    ]);
    assert_eq!(said.json["controllers"], expected);

    // Two controllers that wait for the same thing give one line, with the longest time.
    let longer = Decided {
        lasts: Duration::from_secs(600),
        ..decided(Kind::NoSpare, &[4])
    };
    users(&mut facts).decided.insert(id(5), longer);
    let (said, _) = view(&users_level(), &facts).expect("an answer");
    let lines = said
        .text
        .lines()
        .filter(|line| line.starts_with("The repair"));
    let lines: Vec<_> = lines.collect();
    let issue =
        "The repair waits for a spare to replace the acceptor of 10.0.0.4:4500, for 10 min.";
    assert_eq!(lines, [issue]);
}

#[test]
fn the_status_of_a_journal_that_moved_gives_its_nodes_now() {
    // `users` was born on 1, 4, 5 and 2, and its spare node 3 took the place of 4.
    let mut facts = well();
    users_now(&mut facts).members = [1, 3, 5, 2].map(NodeId).to_vec();
    let (users, _) = view(&users_level(), &facts).expect("an answer");
    let roles = users.json["roles"].as_array().expect("the roles");
    let acceptors = |spare: bool| {
        let of = roles
            .iter()
            .filter(|role| role["role"] == "acceptor" && role["spare"] == spare);
        of.map(|role| role["node"].clone()).collect::<Vec<_>>()
    };
    let at = |n| json!(socket(n).to_string());
    assert_eq!(acceptors(false), [1, 2, 3, 5].map(at));
    assert_eq!(acceptors(true), [at(4)]);
}

/// Another machine has the seat of the spare acceptor of `users` on machine 3: nobody
/// waits for machine 3, and its node is a spare again when it comes back.
#[test]
fn a_seat_that_another_machine_took_shows_only_while_its_machine_answers() {
    let spares = |facts: &Facts| {
        let users = line(&report(facts), "acme/default/users").clone();
        let roles = users.roles.into_iter().flatten();
        let spares = roles.filter(|role| role.spare && role.duty == Duty::Acceptor);
        spares.map(|role| role.on).collect::<Vec<_>>()
    };
    let mut facts = well();
    kill(&mut facts, 3);
    assert_eq!(spares(&facts), [id(3)]);
    let of_users = users(&mut facts);
    let described_before = of_users.description.as_ref().expect("a description");
    let mut booking = described_before.booking().clone();
    booking.nodes.left.insert(NodeId(3));
    of_users.description = Some(described(&booking));
    assert_eq!(spares(&facts), []);
    facts.asked.insert(socket(3), Asked::Is(id(3)));
    set_health(&mut facts, 3, Health::Answers);
    assert_eq!(spares(&facts), [id(3)]);
}

#[test]
fn a_thing_that_is_not_there_is_an_error() {
    let facts = well();
    let failed = |level: &Level, facts: &Facts| {
        let failed = view(level, facts).map(|(answer, _)| answer.text);
        failed.expect_err("an error")
    };
    let node = failed(&of_node(9), &facts);
    assert_eq!(node.to_string(), "the cell has no node 10.0.0.9:4500");
    let of = Level::Tenant {
        tenant: tenant("nobody"),
    };
    let nobody = failed(&of, &facts);
    assert_eq!(nobody.to_string(), "tenant nobody does not exist");
    let journal = "acme/default/user".parse().expect("a path");
    let user = failed(&Level::Journal { journal }, &facts);
    assert_eq!(user.to_string(), "journal acme/default/user does not exist");

    // Control: with no list, nobody says that a thing does not exist.
    let mut facts = well();
    (facts.tenants, facts.machines) = (None, None);
    for level in [of_node(9), of, users_level()] {
        let error = failed(&level, &facts);
        assert!(matches!(error, CommandError::Unknown(_)), "{error}");
    }
}

#[test]
fn a_cell_that_is_well() {
    let facts = well();
    assert_eq!(summary(&facts), is(true, "healthy", "1 node"));
    assert_eq!(report(&facts).spares, Some(1));
    assert_eq!(issues(&facts), [""; 0]);
    let grid = &answer(&facts).1["new_journals"]["grid"];
    assert_eq!(*grid, json!({"rows": 2, "columns": 2}));
}

#[test]
fn the_controller_gives_the_state_of_a_machine() {
    let mut facts = well();
    set_health(&mut facts, 3, Health::Silent);
    facts.asked.insert(socket(3), Asked::Silent);
    set_health(&mut facts, 4, Health::Unknown);
    let controller = facts.controller.as_mut().expect("a controller");
    controller.health.remove(&id(5));
    let report = report(&facts);
    assert_eq!(machine(&report, 1), MachineState::Answers);
    assert_eq!(machine(&report, 3), MachineState::Silent);
    // Control: the health "unknown" never prints as "answers".
    assert_eq!(machine(&report, 4), MachineState::Unknown);
    assert_eq!(machine(&report, 5), MachineState::Unknown);
    let state = |n: u8| {
        let row = row(&facts, &format!("10.0.0.{n}:4500"));
        let state = row.split_once('(').and_then(|(_, row)| row.split_once(';'));
        state.expect("a state").0.to_owned()
    };
    let states: Vec<String> = (1..=5).map(state).collect();
    assert_eq!(states, ["up", "up", "DOWN", "unknown", "unknown"]);
}

#[test]
fn a_load_is_old_when_the_controller_does_not_hear_the_node() {
    const TITLE: &str = "\nLoad:\n";
    const OLD: &str = "\nLoad, when the controller last heard the node:\n";
    let page = |facts: &Facts| {
        let level = of_node(2);
        view(&level, facts).expect("an answer").0
    };
    let is_old = |facts: &Facts| page(facts).json["load"]["is_old"].clone();
    let mut facts = well();
    assert!(page(&facts).text.contains(TITLE));
    assert_eq!(is_old(&facts), false);
    // The tool does not reach the node, and the controller does.
    facts.asked.insert(socket(2), Asked::Silent);
    assert!(page(&facts).text.contains(TITLE), "{}", page(&facts).text);
    assert_eq!(is_old(&facts), false);
    // The other way round.
    let mut facts = well();
    set_health(&mut facts, 2, Health::Silent);
    facts.heard.insert(id(2), BTreeSet::new());
    assert!(page(&facts).text.contains(OLD), "{}", page(&facts).text);
    assert_eq!(is_old(&facts), true);
}

/// The answer of a node to the tool is a fact. The word of the controller says only that
/// it heard none.
#[test]
fn a_node_that_answers_is_up_when_the_controller_does_not_hear_it() {
    let mut facts = well();
    set_health(&mut facts, 3, Health::Silent);
    // It answered before the controller did, so it can be gone since then.
    assert_eq!(machine(&report(&facts), 3), MachineState::Silent);
    facts.heard.insert(id(3), BTreeSet::new());
    assert_eq!(machine(&report(&facts), 3), MachineState::Answers);
    assert_eq!(state(&facts, "acme/default/users"), JournalState::Healthy);
    let (text, _) = answer(&facts);
    assert!(text.starts_with("The cell is available, but has issues."));
    let issue = "Node 10.0.0.3:4500 is up, but the controller does not hear it.";
    assert!(text.contains(issue), "{text}");
    assert!(!text.contains("DOWN"), "{text}");
    let row = self::row(&facts, "10.0.0.3:4500");
    assert!(row.contains("(up; "), "{row}");
    assert!(row.contains("not heard by the controller"), "{row}");
    let heard = |facts: &Facts| answer(facts).1["nodes"][2]["heard_by_controller"].clone();
    assert_eq!(heard(&facts), false);
    // The controller gives the load, so the one of a node that it does not hear is old.
    let mut loaded = facts.clone();
    let controller = loaded.controller.as_mut().expect("a controller");
    controller.load.insert(id(3), load(4));
    assert_eq!(answer(&loaded).1["nodes"][2]["load"]["is_old"], true);
    let loaded = self::row(&loaded, "10.0.0.3:4500");
    assert!(!loaded.contains("cpu"), "{loaded}");
    let mut alone = facts.clone();
    alone.controller = None;
    assert_eq!(heard(&alone), json!(null));

    // The controller puts no journal on a node that it does not hear.
    let waits = "A create waits: the controller hears 3 nodes, and a new journal needs 4.";
    assert!(!text.contains("A create waits"), "{text}");
    set_health(&mut facts, 4, Health::Silent);
    facts.heard.insert(id(4), BTreeSet::new());
    let (text, _) = answer(&facts);
    assert!(text.contains(waits), "{text}");
}

/// The controller has an old report of a node that it does not hear, or none.
#[test]
fn an_unheard_node_says_itself_which_store_it_lost() {
    let mut facts = well();
    set_health(&mut facts, 3, Health::Silent);
    let description = facts.control.description.clone().expect("a booking");
    let booking = description.booking();
    let (role, _) = (booking
        .tasks()
        .find(|(role, on)| *on == id(3) && matches!(role, Role::Node(_))))
    .expect("an acceptor on the node 3");
    let task = Task {
        tenant: booking.tenant,
        journal: booking.journal,
        role,
    };
    facts.heard.insert(id(3), BTreeSet::from([task.name()]));
    let now = state(&facts, "paros/cell-00000000000000ce/control");
    assert!(matches!(now, JournalState::Healing(_)), "{now:?}");

    // It started again, and did not open its stores yet. The controller knows better.
    facts.heard.insert(id(3), BTreeSet::new());
    let controller = facts.controller.as_mut().expect("a controller");
    controller.lost.insert(task.name());
    let now = state(&facts, "paros/cell-00000000000000ce/control");
    assert!(matches!(now, JournalState::Healing(_)), "{now:?}");
}

#[test]
fn a_machine_that_did_not_answer_the_tool_never_answers() {
    let mut facts = well();
    facts.asked.insert(socket(4), Asked::Silent);
    assert_eq!(machine(&report(&facts), 4), MachineState::Unknown);
    assert_eq!(
        state(&facts, "acme/default/users"),
        JournalState::Healing(Healing::Unknown)
    );
}

#[test]
fn with_no_controller_the_call_of_the_tool_decides() {
    let mut facts = well();
    facts.controller = None;
    facts.asked.insert(socket(4), Asked::Silent);
    facts.asked.remove(&socket(5));
    let now = report(&facts);
    assert_eq!(now.controller, Controller::None);
    assert_eq!(machine(&now, 1), MachineState::Answers);
    assert_eq!(machine(&now, 4), MachineState::Silent);
    assert_eq!(machine(&now, 5), MachineState::Unknown);

    // A machine answers, and it does not say its id.
    facts.asked.insert(socket(1), Asked::Answers);
    assert_eq!(machine(&report(&facts), 1), MachineState::Unknown);

    // The address answers, and nobody says which machine the cell has there.
    facts.asked.insert(socket(1), Asked::Is(id(1)));
    facts.machines = None;
    assert_eq!(
        state(&facts, "paros/cell-00000000000000ce/control"),
        JournalState::Unknown
    );
}

#[test]
fn a_new_machine_at_an_address_is_not_the_old_one() {
    let mut facts = well();
    facts.asked.insert(socket(4), Asked::Is(id(6)));
    for controller in [facts.controller.clone(), None] {
        facts.controller = controller;
        let now = report(&facts);
        assert_eq!(machine(&now, 4), MachineState::New);
        // The members of the old one are gone.
        let healing = JournalState::Healing(Healing::Silent);
        assert_eq!(state(&facts, "acme/default/users"), healing);
        let row = row(&facts, "10.0.0.4:4500");
        assert!(row.contains(" (new; "), "{row}");
        assert_eq!(value(&facts, "Nodes"), "5 (1 new)");
        let new = "Node 10.0.0.4:4500 is new. The cell did not take it yet.";
        assert_eq!(issues(&facts)[0], new);
    }
    // The controller knows that the old one is gone, and the new one can even
    // be the controller.
    facts.controller = well().controller;
    set_health(&mut facts, 4, Health::Silent);
    facts.controller.as_mut().expect("a controller").socket = socket(4);
    assert_eq!(machine(&report(&facts), 4), MachineState::New);
}

#[test]
fn a_machine_that_the_controller_knows_is_registered() {
    let mut facts = well();
    // The list of the machines is from before the registration.
    facts.asked.insert(socket(4), Asked::Is(id(6)));
    set_health(&mut facts, 6, Health::Answers);
    assert_eq!(machine(&report(&facts), 4), MachineState::Unknown);
}

#[test]
fn a_controller_that_does_not_answer_is_not_none() {
    let mut facts = well();
    facts.controller = None;
    facts.named = Controller::Silent(socket(2));
    let wait = "The controller is down. Another node takes its place, and a create waits.";
    assert_eq!(issues(&facts), [wait]);
}

#[test]
fn a_machine_that_lost_its_disk_counts_in_no_number() {
    let mut facts = well();
    let machines = facts.machines.as_mut().expect("the machines");
    machines.get_mut(&id(4)).expect("machine 4").in_service = false;
    let replacement = MachineFact {
        socket: socket(4),
        in_service: true,
    };
    machines.insert(id(6), replacement);
    facts.asked.insert(socket(4), Asked::Is(id(6)));
    set_health(&mut facts, 6, Health::Answers);
    facts.controller.as_mut().expect("a controller").socket = socket(4);
    // The address answers: it is the replacement, and the old members are
    // gone.
    assert_eq!(
        state(&facts, "acme/default/users"),
        JournalState::Healing(Healing::Silent)
    );
    assert_eq!(line(&report(&facts), "acme/default/orders").spares, Some(0));
    let lines = report(&facts).machines.expect("the machines");
    let lost = lines.iter().find(|line| line.state == MachineState::Lost);
    assert_eq!(lost.expect("machine 4").journals, Some((0, 0)));
    let four = "10.0.0.4:4500          (up; 0 journals; controller)";
    assert_eq!(row(&facts, "10.0.0.4:4500"), four);
    let (text, _) = answer(&facts);
    // One line for each address, however many disks it lost.
    assert_eq!(
        text.matches("10.0.0.4:4500          (").count(),
        1,
        "{text}"
    );
    // The heal takes the one spare node of a journal.
    let warning =
        "no spare left: the next node that loses its disk must join again before they heal.";
    let warned = |facts: &Facts| issues(facts).iter().any(|note| note.ends_with(warning));
    assert!(issues(&facts).iter().any(|issue| issue == SLOW));
    assert!(warned(&facts));

    // A second disk is lost.
    let machines = facts.machines.as_mut().expect("the machines");
    machines.get_mut(&id(5)).expect("machine 5").in_service = false;
    let replacement = MachineFact {
        socket: socket(5),
        in_service: true,
    };
    machines.insert(id(7), replacement);
    facts.asked.insert(socket(5), Asked::Is(id(7)));
    set_health(&mut facts, 7, Health::Answers);
    assert_eq!(line(&report(&facts), "acme/default/orders").spares, Some(0));
    assert!(warned(&facts));
    // A dead machine that holds no spare changes nothing of that.
    facts.asked.insert(socket(5), Asked::Silent);
    set_health(&mut facts, 7, Health::Silent);
    assert!(warned(&facts));
    // One that holds a spare can bring it back.
    kill(&mut facts, 3);
    assert!(!warned(&facts));
}

#[test]
fn status_says_that_too_few_machines_answer_for_a_new_journal() {
    let mut facts = well();
    kill(&mut facts, 4);
    let waits = "A create waits: 3 nodes are up, and a new journal needs 4.".to_owned();
    assert!(!issues(&facts).contains(&waits));
    kill(&mut facts, 5);
    assert!(issues(&facts).contains(&waits), "{:?}", issues(&facts));
}

#[test]
fn with_no_list_of_machines_the_silent_addresses_still_show() {
    let mut facts = well();
    facts.machines = None;
    kill(&mut facts, 4);
    assert_eq!(value(&facts, "Nodes"), "unknown");
    let (text, _) = answer(&facts);
    assert!(text.ends_with("\nNode details:\n  unknown\n"), "{text}");
    let silent = "Node 10.0.0.4:4500 did not answer.";
    let list = "Nobody could list the nodes of the cell.";
    let healing = "1 journal is healing: acme/default/users.";
    assert_eq!(issues(&facts), [list, silent, healing, SLOW]);
    assert_eq!(answer(&facts).1["nodes"], Json::Null);
}

#[test]
fn a_journal_that_gave_no_answer_is_never_healthy() {
    // Control: no answer of `members()`, and every machine answers.
    let mut facts = well();
    *users(&mut facts) = JournalFact {
        members: None,
        silent: true,
        ..users(&mut facts).clone()
    };
    assert_eq!(state(&facts, "acme/default/users"), JournalState::NoAnswer);
    assert_eq!(summary(&facts), is(false, "degraded", "unknown"));
    assert_eq!(report(&facts).spares, None);
    let users = json!({
        "journal": "acme/default/users", "state": "no_answer", "can_lose_nodes": null, "spares": null,
        "reason": "no leader of it answered",
    });
    assert_eq!(answer(&facts).1["journals"][3], users);

    // The nodes that the cell booked for it say what is wrong.
    kill(&mut facts, 4);
    let (users, available) = view(&users_level(), &facts).expect("an answer");
    assert!(!available);
    let start = "The journal acme/default/users does not answer.\n\n\
                 Node 10.0.0.4:4500 is DOWN: parosctl node status 10.0.0.4:4500\n\
                 Nobody could say which nodes have its roles.\n";
    assert!(users.text.starts_with(start), "{}", users.text);
}

#[test]
fn a_member_that_the_description_does_not_hold_is_unknown() {
    let mut facts = well();
    users_now(&mut facts).members[0] = NodeId(77);
    assert_eq!(state(&facts, "acme/default/users"), JournalState::Unknown);

    let mut facts = well();
    users_now(&mut facts).pool.push(NodeId(77));
    assert_eq!(state(&facts, "acme/default/users"), JournalState::Unknown);

    let mut facts = well();
    let set = vec![MatchmakerId(11), MatchmakerId(77), MatchmakerId(15)];
    users_now(&mut facts).matchmakers = MatchmakerSet::new(MatchmakerGeneration::default(), set);
    assert_eq!(state(&facts, "acme/default/users"), JournalState::Unknown);
    assert_eq!(summary(&facts), is(false, "unknown", "unknown"));
}

#[test]
fn a_journal_in_a_move_heals() {
    let mut facts = well();
    users_now(&mut facts).moving = true;
    assert_eq!(
        state(&facts, "acme/default/users"),
        JournalState::Healing(Healing::Moving)
    );
    let (users, _) = view(&users_level(), &facts).expect("an answer");
    let means = "  Health                 - HEALING: it moves to other nodes\n";
    assert!(users.text.contains(means), "{}", users.text);
}

#[test]
fn a_move_makes_the_fault_tolerance_unknown() {
    // Machine 4 died, and `users` moves from 1, 4, 5 and 2 to 1, 3, 5
    // and 2. The old configuration still counts: one more stop breaks it.
    let mut facts = well();
    kill(&mut facts, 4);
    *users(&mut facts) = journal([1, 3, 5, 2], 4);
    users_now(&mut facts).moving = true;
    let report = report(&facts);
    assert_eq!(line(&report, "acme/default/users").tolerance, None);
    assert_eq!(summary(&facts), is(true, "healing", "unknown"));
}

#[test]
fn a_journal_with_a_dead_matchmaker_heals() {
    let mut facts = well();
    // The nodes left machine 4, and the matchmakers did not yet.
    users_now(&mut facts).members = vec![NodeId(1), NodeId(3), NodeId(5), NodeId(2)];
    kill(&mut facts, 4);
    let report = report(&facts);
    let users = line(&report, "acme/default/users");
    assert_eq!(users.state, JournalState::Healing(Healing::Silent));
    assert_eq!(
        users.tolerance,
        Some(0),
        "the matchmakers are the weak half"
    );
    // Spare node: 4, which is dead. Spare matchmakers: 2 and 3.
    assert_eq!(users.spares, Some(0), "the nodes are the weak half");
    // Machine 2 holds a node of `users` and a spare matchmaker: a member.
    let machines = report.machines.as_ref().expect("the machines");
    assert_eq!(machines[1].journals, Some((5, 0)));
}

#[test]
fn a_journal_with_no_spare_for_a_dead_member_cannot_heal() {
    // Machine 3 holds the one spare node of `users`, and machine 4 a member.
    let mut facts = well();
    kill(&mut facts, 4);
    kill(&mut facts, 3);
    assert_eq!(
        state(&facts, "acme/default/users"),
        JournalState::CannotHeal
    );
    assert_eq!(summary(&facts), is(true, "stuck", "0 nodes"));
    let stuck = "STUCK: no spare is left for a member that is down or lost its disk";
    assert_eq!(value(&facts, "Journal health"), stuck);

    // A move is under way: the target can hold the last spare already.
    users_now(&mut facts).moving = true;
    let healing = JournalState::Healing(Healing::Silent);
    assert_eq!(state(&facts, "acme/default/users"), healing);
}

/// The task `role` of the test journals lost its store, and its machine
/// answers.
fn lose(facts: &mut Facts, role: Role) {
    let task = Task {
        tenant: TenantId(1),
        journal: JournalId(9),
        role,
    };
    let controller = facts.controller.as_mut().expect("a controller");
    controller.lost.insert(task.name());
}

#[test]
fn a_spare_that_lost_its_store_is_no_spare() {
    // Machine 3 answers, and the spare node of `users` on it is gone.
    let mut facts = well();
    lose(&mut facts, Role::Node(NodeId(3)));
    let report_now = report(&facts);
    let users = line(&report_now, "acme/default/users");
    assert_eq!(
        (users.state, users.spares),
        (JournalState::Healthy, Some(0))
    );
    assert_eq!(users.tolerance, Some(1));

    kill(&mut facts, 4);
    assert_eq!(
        state(&facts, "acme/default/users"),
        JournalState::CannotHeal
    );
}

#[test]
fn only_a_machine_that_answers_says_that_a_store_is_lost() {
    let waits = |facts: &Facts| {
        let machines = report(facts).machines.expect("the machines");
        let three = machines.iter().find(|line| line.socket == socket(3));
        three.and_then(|line| line.journals).expect("a count").1
    };
    // The last report of machine 3, which is silent now, is an old one.
    let mut facts = well();
    kill(&mut facts, 3);
    let spares = waits(&facts);
    lose(&mut facts, Role::Node(NodeId(3)));
    lose(&mut facts, Role::Matchmaker(MatchmakerId(13)));
    assert_eq!(waits(&facts), spares);

    // Another machine has its address, and reports the tasks of its earlier life.
    facts.asked.insert(socket(3), Asked::Is(id(9)));
    assert_eq!(waits(&facts), spares);

    let mut facts = well();
    lose(&mut facts, Role::Node(NodeId(3)));
    lose(&mut facts, Role::Matchmaker(MatchmakerId(13)));
    assert_eq!(waits(&facts) + 1, spares);
}

/// The journal `users` where nothing is on machine 4 but the task `index` of
/// each role with an index.
fn only_index_tasks_on_four(facts: &mut Facts) {
    *users(facts) = journal([1, 2, 3, 5], 4);
    let fact = users(facts);
    let mut booking = fact
        .description
        .as_ref()
        .expect("a journal")
        .booking()
        .clone();
    for (seat, on) in &mut booking.places {
        if seat.index == 0 {
            *on = vec![id(4)];
        }
    }
    fact.description = Some(described(&booking));
}

#[test]
fn a_journal_with_a_dead_index_task_is_short() {
    let mut facts = well();
    only_index_tasks_on_four(&mut facts);
    assert_eq!(state(&facts, "acme/default/users"), JournalState::Healthy);

    set_health(&mut facts, 4, Health::Unknown);
    let healing = JournalState::Healing(Healing::Unknown);
    assert_eq!(state(&facts, "acme/default/users"), healing);

    kill(&mut facts, 4);
    let now = report(&facts);
    let users_now = line(&now, "acme/default/users");
    assert_eq!(users_now.state, JournalState::Short);
    assert_eq!(users_now.down, IndexRole::ALL.into());
    // Two of three replicas are left: one more, and no move ends.
    assert_eq!(users_now.tolerance, Some(0));
    assert_eq!(summary(&facts), is(true, "short", "0 nodes"));
    let short = "SHORT: a role is short of a task, until another node runs it";
    assert_eq!(value(&facts, "Journal health"), short);
    assert_eq!(issues(&facts)[1], "1 journal is short: acme/default/users.");

    // The state of the machine of a second replica is unknown.
    set_health(&mut facts, 2, Health::Unknown);
    let unknown = JournalState::Healing(Healing::Unknown);
    assert_eq!(state(&facts, "acme/default/users"), unknown);
    set_health(&mut facts, 2, Health::Answers);

    // A move goes on with two replicas.
    users(&mut facts).members.as_mut().expect("members").moving = true;
    let healing = JournalState::Healing(Healing::Moving);
    assert_eq!(state(&facts, "acme/default/users"), healing);
}

/// The cell gave the other tasks of the dead node to node 5.
#[test]
fn the_slow_writes_have_the_role_that_is_down() {
    let mut facts = well();
    only_index_tasks_on_four(&mut facts);
    let known = users(&mut facts).description.as_ref();
    let mut booking = known.expect("a journal").booking().clone();
    for (seat, on) in &mut booking.places {
        if seat.index == 0 && seat.role != IndexRole::Replica {
            on.push(id(5));
        }
    }
    users(&mut facts).description = Some(described(&booking));
    kill(&mut facts, 4);
    let report = report(&facts);
    let down = &line(&report, "acme/default/users").down;
    assert_eq!(*down, [IndexRole::Replica].into());
    let slow = "Some writes are slow: a replica of 1 journal is down.";
    assert!(issues(&facts).iter().any(|issue| issue == slow));
}

#[test]
fn a_journal_with_one_replica_left_waits_for_other_nodes() {
    let mut facts = well();
    only_index_tasks_on_four(&mut facts);
    kill(&mut facts, 4);
    lose(&mut facts, Role::Replica(1));
    let healing = JournalState::Healing(Healing::Replicas);
    assert_eq!(state(&facts, "acme/default/users"), healing);
    let healing_now = value(&facts, "Journal health");
    let why = "too few replicas are up to move it, until other nodes run them";
    assert!(healing_now.contains(why), "{healing_now}");
    // A move that runs does not end before that either.
    users(&mut facts).members.as_mut().expect("members").moving = true;
    assert_eq!(state(&facts, "acme/default/users"), healing);
}

/// Replica 1 is new, and copies the log.
#[test]
fn the_status_of_a_journal_says_how_far_a_new_replica_is() {
    let page = |copied: [(u32, u64); 2]| {
        let mut facts = well();
        users(&mut facts).copied = copied.into();
        let (answer, _) = view(&users_level(), &facts).expect("an answer");
        (answer.text.matches("(has 25% of the log)").count(), answer)
    };
    let (_, answer) = page([(0, 40), (1, 0)]);
    let text = answer.text;
    assert_eq!(text.matches("(has 0% of the log)").count(), 1, "{text}");
    let (new, answer) = page([(0, 40), (1, 10)]);
    assert_eq!(new, 1, "{}", answer.text);
    assert_eq!(
        answer
            .json
            .to_string()
            .matches("\"log_percent\":25")
            .count(),
        1
    );
    // Control: a replica that holds the log says nothing.
    let (new, answer) = page([(0, 40), (1, 40)]);
    assert_eq!(new, 0);
    assert!(!answer.text.contains("of the log"), "{}", answer.text);
}

#[test]
fn a_journal_with_no_task_of_a_role_is_unavailable() {
    for role in [
        Role::Replica,
        Role::ProxyLeader,
        Role::Batcher,
        Role::Unbatcher,
    ] {
        let mut facts = well();
        for index in 0..3 {
            assert_ne!(
                state(&facts, "acme/default/users"),
                JournalState::Unavailable
            );
            lose(&mut facts, role(index));
        }
        let now = report(&facts);
        let users = line(&now, "acme/default/users");
        assert_eq!(users.state, JournalState::Unavailable, "{role:?}");
        assert_eq!(users.tolerance, Some(0));
    }
}

#[test]
fn a_member_that_lost_its_store_does_not_answer() {
    let mut facts = well();
    lose(&mut facts, Role::Node(NodeId(4)));
    let report_now = report(&facts);
    let users = line(&report_now, "acme/default/users");
    assert_eq!(users.state, JournalState::Healing(Healing::Silent));
    assert_eq!(users.tolerance, Some(0));
}

#[test]
fn a_journal_with_no_spare_matchmaker_cannot_heal() {
    // `users` has its matchmakers on machines 1, 4 and 5, and its spare ones
    // on 2 and 3. Its spare node on machine 3 answers.
    let mut facts = well();
    lose(&mut facts, Role::Matchmaker(MatchmakerId(12)));
    lose(&mut facts, Role::Matchmaker(MatchmakerId(13)));
    assert_eq!(state(&facts, "acme/default/users"), JournalState::Healthy);
    lose(&mut facts, Role::Matchmaker(MatchmakerId(14)));
    assert_eq!(
        state(&facts, "acme/default/users"),
        JournalState::CannotHeal
    );
}

#[test]
fn a_journal_with_no_quorum_is_unavailable() {
    let mut facts = well();
    kill(&mut facts, 4);
    kill(&mut facts, 5);
    let report = report(&facts);
    assert_eq!(
        line(&report, "acme/default/users").state,
        JournalState::Unavailable
    );
    assert_eq!(report.tolerance, Some(0));
    assert_eq!(summary(&facts), is(false, "degraded", "0 nodes"));
    assert_eq!(
        issues(&facts),
        [
            "Node 10.0.0.4:4500 is DOWN. Start it again.",
            "Node 10.0.0.5:4500 is DOWN. Start it again.",
            "1 journal is unavailable: acme/default/users.",
            "4 journals are stuck: paros/cell-00000000000000ce/control, paros/cell-00000000000000ce/election, acme/default/orders and 1 more.",
            "A create waits: 3 nodes are up, and a new journal needs 4.",
            SLOW,
        ]
    );
    // Its status says so too, and the ones of the tenant.
    assert!(!view(&users_level(), &facts).expect("an answer").1);
    let of = |name| Level::Tenant {
        tenant: tenant(name),
    };
    assert!(!view(&of("acme"), &facts).expect("an answer").1);
    assert!(view(&of("bank"), &facts).expect("an answer").1);
}

#[test]
fn an_unavailable_journal_is_worse_than_a_silent_one() {
    // One journal has too few members that answer, and no leader of another one
    // answered.
    let mut facts = well();
    kill(&mut facts, 4);
    kill(&mut facts, 5);
    facts.election = JournalFact {
        silent: true,
        ..JournalFact::default()
    };
    assert_eq!(summary(&facts), is(false, "degraded", "unknown"));
    let issues = issues(&facts);
    let unavailable = "1 journal is unavailable: acme/default/users.";
    assert_eq!(
        issues[2..4],
        [
            unavailable,
            "1 journal does not answer: paros/cell-00000000000000ce/election."
        ]
    );
}

#[test]
fn a_new_controller_makes_the_journals_unknown_not_unavailable() {
    let mut facts = well();
    for n in 1..=5 {
        set_health(&mut facts, n, Health::Unknown);
    }
    let now = report(&facts);
    let states = now.journals.iter().map(|line| line.state);
    assert_eq!(states.collect::<Vec<_>>(), [JournalState::Unknown; 5]);
    assert_eq!(now.tolerance, None);
    assert_eq!(value(&facts, "Nodes"), "5 (5 unknown)");
    assert_eq!(value(&facts, "Journal health"), "unknown");
}

#[test]
fn the_fault_tolerance_is_the_one_of_the_weakest_journal() {
    // Control: machine 4 is only a spare of the control journal, so that
    // journal alone would say one machine.
    let mut facts = well();
    kill(&mut facts, 4);
    let report = report(&facts);
    assert_eq!(
        line(&report, "paros/cell-00000000000000ce/control").tolerance,
        Some(1)
    );
    assert_eq!(report.tolerance, Some(0));
}

#[test]
fn a_journal_of_the_cell_counts_as_every_other_one() {
    let mut facts = well();
    (facts.election.members, facts.election.silent) = (None, true);
    assert_eq!(summary(&facts), is(false, "degraded", "unknown"));
    assert_eq!(value(&facts, "Journals"), "3, and 2 of paros");
    assert_eq!(
        issues(&facts),
        ["1 journal does not answer: paros/cell-00000000000000ce/election."]
    );
}

#[test]
fn a_list_that_no_machine_gave_is_never_an_available_cell() {
    let mut no_tenants = well();
    no_tenants.tenants = None;
    assert_eq!(report(&no_tenants).tenants, None);
    let mut no_journals = well();
    let tenants = no_journals.tenants.as_mut().expect("the tenants");
    tenants.insert(tenant("bank"), None);
    assert_eq!(report(&no_journals).tenants, Some(2));
    for facts in [no_tenants, no_journals] {
        // Each journal that is known is healthy, and the cell is not.
        assert_eq!(summary(&facts), is(false, "unknown", "unknown"));
        let now = report(&facts);
        assert_eq!((now.count, now.tolerance, now.spares), (None, None, None));
        assert_eq!(value(&facts, "Journals"), "unknown");
        assert_eq!(value(&facts, "Records"), "unknown");
        let unknown = "Nobody could list all the journals of the cell.";
        assert_eq!(issues(&facts), [unknown]);
        let (text, json) = answer(&facts);
        assert!(
            text.contains("10.0.0.1:4500          (up; journals unknown; cpu 4%;"),
            "{text}"
        );
        assert_eq!(json["every_journal_is_known"], false);
    }
}

#[test]
fn a_cell_with_no_controller_says_what_still_works() {
    let mut facts = well();
    facts.controller = None;
    let none = "The cell has no controller now. A create waits.";
    assert_eq!(summary(&facts), is(true, "healthy", "1 node"));
    assert_eq!(issues(&facts), [none]);
    assert_eq!(answer(&facts).1["controller"], Json::Null);
    *users(&mut facts) = JournalFact {
        members: None,
        silent: true,
        ..users(&mut facts).clone()
    };
    assert_eq!(summary(&facts), is(false, "degraded", "unknown"));
    assert_eq!(
        issues(&facts),
        ["1 journal does not answer: acme/default/users.", none]
    );
}

#[test]
fn a_journal_that_nobody_asked_is_unknown() {
    let mut facts = well();
    *users(&mut facts) = JournalFact::default();
    assert_eq!(state(&facts, "acme/default/users"), JournalState::Unknown);
    assert_eq!(summary(&facts), is(false, "unknown", "unknown"));
}

/// The address `n`, which another cell has.
fn move_away(facts: &mut Facts, n: u8) {
    let other = Asked::OtherCell(CellId(0xCF));
    facts.asked.insert(socket(n), other);
}

#[test]
fn an_address_of_another_cell_is_no_dead_node() {
    let mut facts = well();
    move_away(&mut facts, 6);
    let other = "The address 10.0.0.6:4500 is in another cell: 00000000000000cf.";
    assert_eq!(issues(&facts), [other]);
    assert!(summary(&facts).0);
    // With no list of the nodes, it is still no silent node.
    facts.machines = None;
    let issues = issues(&facts);
    assert!(issues.contains(&other.to_owned()), "{issues:?}");
    let silent = |line: &String| line.contains("did not answer");
    assert!(!issues.iter().any(silent), "{issues:?}");
}

#[test]
fn a_dead_cell_beside_another_cell() {
    let mut facts = Facts {
        cell: Some(CellId(0xCE)),
        ..dead(1..=2)
    };
    move_away(&mut facts, 2);
    let (text, json) = answer(&facts);
    let expected = "\
The cell 00000000000000ce is unavailable: no node answered.

The address 10.0.0.2:4500 is in another cell: 00000000000000cf.

Nodes that were asked:
  10.0.0.1:4500          (no answer)
";
    assert_eq!(text, expected);
    assert_eq!(json["cell"], "00000000000000ce");
    assert_eq!(json["asked"], json!(["10.0.0.1:4500"]));
    let other = "The address 10.0.0.2:4500 is in another cell: 00000000000000cf.";
    assert_eq!(messages(&json), [other]);
    facts.asked.remove(&socket(1));
    let expected = "\
The cell 00000000000000ce is unavailable: none of its nodes was asked.

The address 10.0.0.2:4500 is in another cell: 00000000000000cf.
";
    assert_eq!(answer(&facts).0, expected);
}

/// The journals of the cell itself are in a namespace of the tenant `paros`. They are there
/// under their whole names, as every other journal, and no count of the tenants has them.
#[test]
fn the_tenant_of_paros() {
    let mut facts = well();
    facts.election.members = None;
    facts.election.silent = true;
    let paros = Level::Tenant {
        tenant: TenantName::paros(),
    };
    let (answer, available) = view(&paros, &facts).expect("an answer");
    assert!(!available);
    let expected = "\
The tenant paros is degraded: 1 journal does not answer.

1 journal does not answer: paros/cell-00000000000000ce/election.

Tenant:
  Note                   - used by paros
  Journal health         - unknown: no leader of it answered
  Journals               - 2
  Records                - 6
  Fault tolerance        - unknown

Journal details:
  paros/cell-00000000000000ce/control  (healthy; 3 records; fault tolerance 1 node)
  paros/cell-00000000000000ce/election (no answer; 3 records; fault tolerance unknown)
";
    assert_eq!(answer.text, expected);
    assert_eq!(answer.json["used_by_paros"], true);

    // They need no list of the tenants, which comes from the control journal.
    facts.tenants = None;
    let of = |name: &str| Level::Journal {
        journal: path(name),
    };
    let control = of("paros/cell-00000000000000ce/control");
    let (control, available) = view(&control, &facts).expect("an answer");
    assert!(available, "{}", control.text);
    let writer = "  Writer                 - only paros itself\n";
    assert!(control.text.contains(writer), "{}", control.text);
    assert_eq!(control.json["writer"], "paros");
    for missing in [
        "paros/cell-00000000000000ce/orders",
        "paros/cell-00000000000000cf/control",
        "paros/default/control",
    ] {
        let error = view(&of(missing), &facts).err().expect("no such journal");
        assert_eq!(error.code(), "journal_not_found", "{missing}");
    }
    // Nobody said which cell this is.
    facts.cell = None;
    let control = of("paros/cell-00000000000000ce/control");
    let error = view(&control, &facts).err().expect("nobody could say");
    assert_eq!(error.code(), "unknown");
}

/// A namespace shows its own journals, and not the ones of another namespace of the
/// tenant whose name starts with the same letters.
#[test]
fn one_namespace() {
    let mut facts = well();
    let tenants = facts.tenants.as_mut().expect("the tenants");
    let acme = tenants.get_mut(&tenant("acme")).expect("acme");
    let more = (path("acme/default2/orders"), journal([1, 2, 3, 5], 4));
    acme.as_mut().expect("its journals").extend([more]);
    facts.namespace = NamespaceFact::There { pinned: false };
    let of = |tenant: &str, namespace: &str| Level::Namespace {
        namespace: NamespacePath {
            tenant: self::tenant(tenant),
            namespace: NamespaceName::new(namespace).expect("a name"),
        },
    };
    let (answer, available) = view(&of("acme", "default"), &facts).expect("an answer");
    assert!(available);
    let expected = "\
The namespace acme/default is available.

Namespace:
  Journal health         - Healthy
  Journals               - 2
  Records                - 6
  Fault tolerance        - 1 node

Journal details:
  acme/default/orders    (healthy; 3 records; fault tolerance 1 node)
  acme/default/users     (healthy; 3 records; fault tolerance 1 node)
";
    assert_eq!(answer.text, expected);
    assert_eq!(answer.json["namespace"], "acme/default");
    assert_eq!(answer.json["pinned"], false);

    facts.namespace = NamespaceFact::There { pinned: true };
    let own = of("paros", "cell-00000000000000ce");
    let (own, _) = view(&own, &facts).expect("an answer");
    let note = "  Note                   - used by paros, stays in its cell\n";
    assert!(own.text.contains(note), "{}", own.text);
    assert_eq!(own.json["pinned"], true);
    assert_eq!(own.json["journals"].as_array().map(Vec::len), Some(2));

    // With no control journal, no node lists the namespaces. The cell still knows its own.
    facts.namespace = NamespaceFact::Unknown;
    let level = of("paros", "cell-00000000000000ce");
    let (unlisted, _) = view(&level, &facts).expect("an answer");
    assert_eq!((unlisted.text, unlisted.json), (own.text, own.json));
    let other = view(&of("paros", "cell-00000000000000cf"), &facts).err();
    assert_eq!(other.expect("no answer").code(), "unknown");

    for (fact, code) in [
        (NamespaceFact::Missing, "namespace_not_found"),
        (NamespaceFact::NoTenant, "tenant_not_found"),
        (NamespaceFact::Unknown, "unknown"),
    ] {
        facts.namespace = fact;
        let error = view(&of("acme", "bills"), &facts).err().expect("no answer");
        assert_eq!(error.code(), code);
    }
    // It is there, and nobody gave its journals: they are not zero.
    facts.namespace = NamespaceFact::There { pinned: false };
    let tenants = facts.tenants.as_mut().expect("the tenants");
    tenants.insert(tenant("acme"), None);
    let error = view(&of("acme", "default"), &facts).err();
    assert_eq!(error.expect("no answer").code(), "unknown");
}

/// A node that is down, and whose address another cell has: a new start of it cannot
/// bring it back, and no level asks for one.
#[test]
fn a_node_whose_address_another_cell_has() {
    let mut facts = well();
    kill(&mut facts, 4);
    move_away(&mut facts, 4);
    let down = "Node 10.0.0.4:4500 is DOWN: its address is in another cell: 00000000000000cf.";
    let lines = issues(&facts);
    assert_eq!(lines[0], down);
    let of_it = |line: &&String| line.contains("another cell");
    assert_eq!(lines.iter().filter(of_it).count(), 1, "{lines:?}");
    let (node, available) = view(&of_node(4), &facts).expect("an answer");
    assert!(!available);
    assert!(node.text.starts_with(&format!("{down}\n")), "{}", node.text);
    assert_eq!(node.json["address_in_cell"], "00000000000000cf");
    assert_eq!(messages(&node.json), [""; 0]);
    let (users, _) = view(&users_level(), &facts).expect("an answer");
    let lines = [
        "Node 10.0.0.4:4500 is DOWN: parosctl node status 10.0.0.4:4500",
        "The address 10.0.0.4:4500 is in another cell: 00000000000000cf.",
    ];
    assert_eq!(messages(&users.json), lines);
}

#[test]
fn every_level_says_that_an_address_is_in_another_cell() {
    let mut facts = well();
    move_away(&mut facts, 6);
    let other = "The address 10.0.0.6:4500 is in another cell: 00000000000000cf.";
    let tenant = Level::Tenant {
        tenant: TenantName::new("acme").expect("a name"),
    };
    let node = of_node(1);
    for level in [of_cell(), node, tenant, users_level()] {
        let (answer, available) = view(&level, &facts).expect("an answer");
        assert!(available, "{level:?}");
        assert!(answer.text.contains(other), "{level:?}: {}", answer.text);
        assert_eq!(messages(&answer.json), [other], "{level:?}");
    }
    // What the cell does not have can be in the other one.
    let missing = [
        (of_node(6), "node_not_found"),
        (
            Level::Tenant {
                tenant: TenantName::new("nobody").expect("a name"),
            },
            "tenant_not_found",
        ),
        (
            Level::Journal {
                journal: "acme/default/nothing".parse().expect("a path"),
            },
            "journal_not_found",
        ),
    ];
    for (level, code) in missing {
        let error = view(&level, &facts).map(|_| ()).expect_err("nothing there");
        assert_eq!(error.code(), code);
        let hint = error.hint().expect("a hint");
        assert!(hint.starts_with(&format!("{other}\nSee all: ")), "{hint}");
    }
}

/// Without the id of the cell, its address names it.
#[test]
fn a_cell_that_nobody_named() {
    let mut facts = well();
    facts.cell = None;
    kill(&mut facts, 4);
    let (universe, _) = view(&Level::Universe, &facts).expect("an answer");
    let line = "The cell 10.0.0.2:4500 has issues: parosctl cell status";
    assert_eq!(messages(&universe.json), [line]);
    assert!(universe.json["cells"][0]["cell"].is_null());
}

#[test]
fn the_hints_on_a_wrong_cell_name_the_flag_of_the_right_program() {
    let cell = CellId(0xCF);
    let hint = |error: ClientError| {
        let error = CommandError::from(error);
        (error.code(), error.hint().expect("a hint"))
    };
    let (code, both) = hint(ClientError::OtherCell(cell));
    assert_eq!(code, "other_cell");
    assert!(both.contains("--cell-id or PAROS_CELL_ID"), "{both}");
    let (_, waits) = hint(InitError::WaitsFor(socket(1), cell).into());
    assert!(waits.contains("start parosd on this node"), "{waits}");
    let (_, none) = hint(InitError::NoSuchCell(cell).into());
    assert!(none.contains("parosctl cell init"), "{none}");
}

/// A cell where no machine of `asked` answers.
fn dead(asked: RangeInclusive<u8>) -> Facts {
    Facts {
        cell: None,
        universe: None,
        is_short: false,
        asked: asked.map(|n| (socket(n), Asked::Silent)).collect(),
        machines: None,
        controller: None,
        named: Controller::Unknown,
        heard: BTreeMap::new(),
        control: JournalFact::default(),
        election: JournalFact::default(),
        tenants: None,
        namespace: NamespaceFact::Unknown,
    }
}

#[test]
fn a_dead_cell_has_no_good_value() {
    let facts = dead(1..=2);
    // Nothing of the tool itself prints as if the cell had said it, at every
    // level.
    let text = "\
The cell is unavailable: no node answered.

Nodes that were asked:
  10.0.0.1:4500          (no answer)
  10.0.0.2:4500          (no answer)
";
    let levels = [Level::Universe, of_cell(), of_node(1), users_level()];
    for level in levels {
        let (answer, available) = view(&level, &facts).expect("an answer");
        assert_eq!((answer.text.as_str(), available), (text, false));
        assert_eq!(answer.json["state"], "no_answer");
    }
    assert!(!report(&facts).is_available());
}

/// The levels that have an answer for the facts of [`well`].
fn levels() -> [Level; 5] {
    [
        Level::Universe,
        of_cell(),
        of_node(4),
        Level::Tenant {
            tenant: tenant("acme"),
        },
        users_level(),
    ]
}

/// `parosctl` asks for more time when an answer has an unknown fact, and only then.
#[test]
fn an_answer_knows_its_unknown_facts() {
    let unknown = |facts: &Facts| {
        levels().map(|level| {
            let (answer, _) = view(&level, facts).expect("an answer");
            (answer.has_unknown(), answer.text)
        })
    };
    // As the command gathers for one journal: it asks for no other one.
    let mut facts = well();
    let [.., (journal, text)] = unknown(&Facts {
        control: JournalFact::default(),
        election: JournalFact::default(),
        ..well()
    });
    assert!(!journal, "{text}");
    for (some, text) in unknown(&facts) {
        assert!(!some, "{text}");
    }
    // One number is enough.
    users(&mut facts).records = None;
    let [_, (cell, text), _, (tenant, _), (journal, _)] = unknown(&facts);
    assert!(cell && tenant && journal, "{text}");
    // So is the state of one node.
    let mut facts = well();
    facts.asked.insert(socket(4), Asked::Late);
    for (some, text) in unknown(&facts) {
        assert!(some, "{text}");
    }
    let (universe, _) = view(&Level::Universe, &facts).expect("an answer");
    assert_eq!(universe.json["cells"][0]["nodes_unknown"], 1);
    // And the controller, which is no issue of one tenant, node or journal.
    let mut facts = well();
    (facts.controller, facts.named) = (None, Controller::Unknown);
    for (some, text) in &unknown(&facts)[..2] {
        assert!(some, "{text}");
    }
    // And a cell in which no node answered in a short time.
    facts.is_short = true;
    facts.asked = (1..=5).map(|n| (socket(n), Asked::Late)).collect();
    for (some, text) in unknown(&facts) {
        assert!(some, "{text}");
    }
}

#[test]
fn a_node_that_had_little_time_is_not_down() {
    // The controller sees the death of a node a little later, so its word alone
    // does not make the node up.
    let mut facts = well();
    facts.asked.insert(socket(4), Asked::Late);
    let level = of_node(4);
    let (node, up) = view(&level, &facts).expect("an answer");
    assert_eq!((&node.json["state"], up), (&json!("unknown"), false));

    facts.controller = None;
    let (cell, _) = view(&of_cell(), &facts).expect("an answer");
    let says = "Node 10.0.0.4:4500 gave no answer yet: it can be only slow.";
    assert!(cell.text.contains(says), "{}", cell.text);
    assert!(!cell.text.contains("DOWN"), "{}", cell.text);

    // No node answered at all in a short time: that is no outage.
    facts.is_short = true;
    for n in 1..=5 {
        facts.asked.insert(socket(n), Asked::Late);
    }
    let (cell, available) = view(&of_cell(), &facts).expect("an answer");
    let says = " is available: no node answered in the short time.";
    assert!(cell.text.starts_with("Nobody could say if the cell"));
    assert!(cell.text.contains(says), "{}", cell.text);
    assert_eq!((&cell.json["available"], available), (&Json::Null, false));
    // In the usual time it is one.
    facts.is_short = false;
    let (cell, _) = view(&of_cell(), &facts).expect("an answer");
    assert_eq!(cell.json["available"], json!(false));
}

/// Machine 4 lost its disk, and the cell healed: machine 6 took its address, its
/// seats with an index, and new spares, and the spares of `users` took the
/// place of its members.
fn replaced() -> Facts {
    replaced_with(|_| ())
}

/// As [`replaced`], and `change` changes the booking of `users`.
fn replaced_with(change: impl FnOnce(&mut Booking)) -> Facts {
    let mut facts = well();
    let machines = facts.machines.as_mut().expect("the machines");
    machines.get_mut(&id(4)).expect("machine 4").in_service = false;
    let new = MachineFact {
        socket: socket(4),
        in_service: true,
    };
    machines.insert(id(6), new);
    facts.asked.insert(socket(4), Asked::Is(id(6)));
    let controller = facts.controller.as_mut().expect("a controller");
    controller.health.remove(&id(4));
    controller.health.insert(id(6), Health::Answers);

    let mut cell = first_cell();
    let register = Command::Register {
        machine: id(6),
        socket: socket(4),
        replaces: Some(id(4)),
    };
    let registered = cell.apply(Seq(0), register);
    registered.expect("the new machine registers");
    let users = users(&mut facts);
    let description = users.description.as_ref().expect("a description");
    let mut booking = description.booking().clone();
    booking.nodes.spares.insert(NodeId(6), id(6));
    booking.matchmakers.spares.insert(MatchmakerId(16), id(6));
    for on in booking.places.values_mut() {
        if on.last() == Some(&id(4)) {
            on.push(id(6));
        }
    }
    change(&mut booking);
    users.description = Some(cell.describe(&booking));
    let now = users.members.as_mut().expect("the members");
    now.members = [1, 2, 3, 5].map(NodeId).to_vec();
    now.pool = (1..=6).map(NodeId).collect();
    let set = [11, 12, 15].map(MatchmakerId).to_vec();
    now.matchmakers = MatchmakerSet::new(MatchmakerGeneration::default(), set);
    facts
}

#[test]
fn a_healed_journal_forgets_the_machine_that_lost_its_disk() {
    let facts = replaced();
    let (users, _) = view(&users_level(), &facts).expect("an answer");
    let expected = "\
The journal acme/default/users is available.

Journal:
  Health                 - Healthy
  Writer                 - everyone
  Records                - 3 (positions 0 to 2)
  Fault tolerance        - 1 node
  Spares left            - 1

Roles:
  Acceptors, grid row 1  - 10.0.0.1:4500, 10.0.0.2:4500
  Acceptors, grid row 2  - 10.0.0.3:4500, 10.0.0.5:4500
  Spare acceptors        - 10.0.0.4:4500
  Matchmakers            - 10.0.0.1:4500, 10.0.0.2:4500, 10.0.0.5:4500
  Spare matchmakers      - 10.0.0.3:4500, 10.0.0.4:4500
  Replicas               - 10.0.0.1:4500, 10.0.0.4:4500, 10.0.0.5:4500
  Proxy leaders          - 10.0.0.1:4500, 10.0.0.4:4500, 10.0.0.5:4500
  Batchers               - 10.0.0.1:4500, 10.0.0.4:4500, 10.0.0.5:4500
  Unbatchers             - 10.0.0.1:4500, 10.0.0.4:4500, 10.0.0.5:4500
  Controllers            - 10.0.0.1:4500, 10.0.0.5:4500

Controller details:
  10.0.0.1:4500          (has nothing to do)
  10.0.0.5:4500          (has nothing to do)
";
    assert_eq!(users.text, expected);
    assert_eq!(messages(&users.json), [""; 0]);

    // The new machine has its own roles, and none of the old one.
    let (node, up) = view(&of_node(4), &facts).expect("an answer");
    assert!(up);
    let of_users = format!(
        "{:<22} (spare acceptor; spare matchmaker; replica; proxy leader; batcher; unbatcher)",
        "acme/default/users"
    );
    assert!(node.text.contains(&of_users), "{}", node.text);
    assert!(!node.text.contains("acme/default/orders"), "{}", node.text);
    assert!(node.text.contains("  Journals               - 1\n"));
}

/// The cell took out node 4, a first member, and the leader still names it in its pool.
#[test]
fn a_node_that_the_cell_took_out_changes_nothing() {
    let (before, _) = view(&users_level(), &replaced()).expect("an answer");
    let facts = replaced_with(|booking| {
        booking.nodes.withdrawn.insert(NodeId(4));
        booking.withdrawals = 1;
    });
    let (now, _) = view(&users_level(), &facts).expect("an answer");
    assert_eq!(now.text, before.text);
}

/// The new machine went down before the journal heard of its node.
#[test]
fn a_spare_that_the_journal_does_not_know_yet_is_a_spare() {
    let mut facts = replaced();
    users_now(&mut facts).pool = (1..=5).map(NodeId).collect();
    facts.asked.insert(socket(4), Asked::Silent);
    set_health(&mut facts, 6, Health::Silent);
    let (users, _) = view(&users_level(), &facts).expect("an answer");
    let acceptors = "  Spare acceptors        - 10.0.0.4:4500 (DOWN)\n";
    assert!(users.text.contains(acceptors), "{}", users.text);
    let matchmakers = "  Spare matchmakers      - 10.0.0.3:4500, 10.0.0.4:4500 (DOWN)\n";
    assert!(users.text.contains(matchmakers), "{}", users.text);
    assert!(users.text.contains("  Spares left            - 0\n"));

    // Once the machine is up, its node can take the place of a lost member.
    facts.asked.insert(socket(4), Asked::Is(id(6)));
    set_health(&mut facts, 6, Health::Answers);
    let (users, _) = view(&users_level(), &facts).expect("an answer");
    assert!(users.text.contains("  Spares left            - 1\n"));
    kill(&mut facts, 2);
    let is = state(&facts, "acme/default/users");
    assert!(matches!(is, JournalState::Healing(_)), "{is:?}");
}

#[test]
fn a_journal_that_did_not_heal_yet_names_the_lost_disk() {
    let mut facts = replaced();
    users_now(&mut facts).members = [1, 4, 5, 2].map(NodeId).to_vec();
    let (users, _) = view(&users_level(), &facts).expect("an answer");
    let lost = "Node 10.0.0.4:4500 lost its disk, and these tasks of the journal: acceptor.";
    assert!(users.text.contains(lost), "{}", users.text);
    assert!(users.text.contains("10.0.0.4:4500 (lost its disk)"));
    // The member is not one of the new machine.
    let (node, _) = view(&of_node(4), &facts).expect("an answer");
    assert!(!node.text.contains("(acceptor"), "{}", node.text);
}

#[test]
fn a_task_that_lost_its_store_shows_on_a_node_that_is_up() {
    let mut facts = well();
    lose(&mut facts, Role::Node(NodeId(4)));
    let (users, _) = view(&users_level(), &facts).expect("an answer");
    let lost = "Node 10.0.0.4:4500 is up, and these tasks on it lost their store: acceptor.";
    assert!(users.text.contains(lost), "{}", users.text);
    let (node, _) = view(&of_node(4), &facts).expect("an answer");
    assert!(
        node.text.contains("(acceptor, lost its store; matchmaker;"),
        "{}",
        node.text
    );
}

#[test]
fn a_node_never_hides_what_is_not_known() {
    let of = |facts: &Facts, n| {
        let (node, _) = view(&of_node(n), facts).expect("an answer");
        (node.text, node.json)
    };
    let mut facts = well();
    facts.controller = None;
    facts.named = Controller::Silent(socket(2));
    let (text, json) = of(&facts, 2);
    assert!(text.contains("- yes, and it does not answer\n"), "{text}");
    assert_eq!(json["controller"], true);
    assert_eq!(json["controller_state"], "down");
    assert_eq!(of(&facts, 1).1["controller"], false);
    assert_eq!(answer(&facts).1["controller_state"], "down");
    facts.named = Controller::Unknown;
    let (text, json) = of(&facts, 2);
    assert!(
        text.contains("  Controls the cell      - unknown\n"),
        "{text}"
    );
    assert_eq!(json["controller"], Json::Null);

    // One journal is not known.
    facts.election = JournalFact::default();
    let (text, json) = of(&facts, 2);
    assert!(
        text.contains("- 4 known, and others can be there\n"),
        "{text}"
    );
    assert_eq!(json["every_journal_is_known"], false);
}

#[test]
fn the_first_sentence_never_calls_an_unknown_state_an_outage() {
    let first = |level: &Level, facts: &Facts| {
        let (answer, available) = view(level, facts).expect("an answer");
        assert!(!available);
        answer.text.lines().next().expect("a line").to_owned()
    };
    let acme = Level::Tenant {
        tenant: tenant("acme"),
    };
    // The two states of a journal that gave no members.
    let mut facts = well();
    (users(&mut facts).members, users(&mut facts).silent) = (None, true);
    let silent = "is degraded: 1 journal does not answer.";
    assert_eq!(first(&of_cell(), &facts), format!("The cell {silent}"));
    assert_eq!(first(&acme, &facts), format!("The tenant acme {silent}"));
    let of = "The journal acme/default/users does not answer.";
    assert_eq!(first(&users_level(), &facts), of);

    users(&mut facts).silent = false;
    let nobody = |thing| format!("Nobody could say if the {thing} is available.");
    assert_eq!(first(&of_cell(), &facts), nobody("cell"));
    assert_eq!(first(&acme, &facts), nobody("tenant acme"));
    assert_eq!(
        first(&users_level(), &facts),
        nobody("journal acme/default/users")
    );

    let mut facts = well();
    kill(&mut facts, 4);
    kill(&mut facts, 5);
    let of = "The journal acme/default/users is unavailable.";
    assert_eq!(first(&users_level(), &facts), of);
}

#[test]
fn a_new_machine_that_the_cell_did_not_take_has_no_roles() {
    let mut facts = well();
    facts.asked.insert(socket(4), Asked::Is(id(6)));
    let level = of_node(4);
    let (node, up) = view(&level, &facts).expect("an answer");
    assert!(!up);
    assert!(node.text.contains("  Journals               - 0\n"));
    assert!(
        node.text.ends_with("Role details:\n  none\n"),
        "{}",
        node.text
    );
    assert_eq!(node.json["journals"], json!([]));
    // It is not the controller, also when the machine before it was the one.
    let mut gone = facts.clone();
    (gone.controller, gone.named) = (None, Controller::Silent(socket(4)));
    let (node, _) = view(&level, &gone).expect("an answer");
    assert!(node.text.contains("  Controls the cell      - no\n"));
    assert_eq!(node.json["controller"], false);
    let four = "10.0.0.4:4500          (new; 0 journals)";
    assert_eq!(row(&facts, "10.0.0.4:4500"), four);
    // The journal names every task that is gone with the disk.
    let (users, _) = view(&users_level(), &facts).expect("an answer");
    let lost = "Node 10.0.0.4:4500 lost its disk, and these tasks of the journal: \
                acceptor, matchmaker, replica, proxy leader, batcher, unbatcher, controller.";
    assert!(users.text.contains(lost), "{}", users.text);
}

#[test]
fn an_outage_with_every_node_up_names_no_dead_node() {
    let mut facts = well();
    for n in [1, 2] {
        lose(&mut facts, Role::Matchmaker(MatchmakerId(10 + n)));
    }
    lose(&mut facts, Role::Matchmaker(MatchmakerId(14)));
    let of = line(&report(&facts), "acme/default/users").state;
    assert_eq!(of, JournalState::Unavailable);
    let (users, _) = view(&users_level(), &facts).expect("an answer");
    let health = "UNAVAILABLE: too many tasks of one role are down or lost their store\n";
    assert!(users.text.contains(health), "{}", users.text);
    assert!(!users.text.contains("DOWN"), "{}", users.text);
}

#[test]
fn a_tenant_with_no_journal_has_no_health() {
    let mut facts = well();
    let tenants = facts.tenants.as_mut().expect("the tenants");
    tenants.insert(tenant("empty"), Some(BTreeMap::new()));
    let level = Level::Tenant {
        tenant: tenant("empty"),
    };
    let (empty, _) = view(&level, &facts).expect("an answer");
    assert!(
        empty
            .text
            .contains("  Journal health         - no journals\n")
    );
    assert_eq!(empty.json["state"], Json::Null);
}

#[test]
fn a_journal_says_who_writes_it() {
    let mut facts = well();
    for (claimed, text, json) in [
        (Some(false), "everyone", json!("everyone")),
        (
            Some(true),
            "only the program that claimed it",
            json!("claimed"),
        ),
        (None, "unknown", Json::Null),
    ] {
        users(&mut facts).claimed = claimed;
        let (of, _) = view(&users_level(), &facts).expect("an answer");
        let line = format!("  Writer                 - {text}\n");
        assert!(of.text.contains(&line), "{}", of.text);
        assert_eq!(of.json["writer"], json);
    }
}

#[test]
fn a_node_says_only_the_load_that_it_measured() {
    let node = |facts: &Facts, n| {
        let (answer, _) = view(&of_node(n), facts).expect("an answer");
        answer
    };
    // It is up, and it measured nothing: no longer time gives more.
    let mut facts = well();
    let three = node(&facts, 3);
    assert!(three.text.contains("\nLoad:\n"), "{}", three.text);
    let absent = three.text.matches("- not measured\n").count();
    assert_eq!(absent, 8, "{}", three.text);
    assert!(!three.has_unknown());
    // No controller gave its load.
    facts
        .controller
        .as_mut()
        .expect("a controller")
        .load
        .clear();
    let one = node(&facts, 1);
    assert!(!one.text.contains("Load"), "{}", one.text);
    assert!(one.json["load"].is_null());
}

//! Each rule of `parosctl status`, from facts made by hand, and its two
//! texts.
//!
//! The cell has five machines, `10.0.0.1` to `10.0.0.5`, machine 2 is the
//! controller, and every test starts from the same facts: all is well.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::ops::RangeInclusive;

use paros_client::{Description, JournalName, MachineId, TenantId, TenantName, WriteLimits};
use paros_consensus::journal::{JournalId, WriterMode};
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId, MatchmakerSet};
use paros_consensus::{Ballot, NodeId};
use paros_control::cell::{
    Booking, Cell, CellId, CellIds, IndexRole, IndexSeat, Plan, Seats, Shape, Task, UniverseId,
};
use paros_journal::config::Role;
use paros_journal::wire::Members;
use paros_protocol::Health;
use parosctl::status::{
    Asked, Controller, ControllerFact, Facts, Healing, JournalFact, JournalLine, JournalState,
    MachineFact, MachineState, Report, print, print_details, report,
};

fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, n], 4500))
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

/// `booking` with the addresses of the cell.
fn described(booking: &Booking) -> Description {
    let ids = CellIds {
        universe: UniverseId(0x0A11),
        cell: CellId(0xCE),
        tenant: TenantId(1),
        control: JournalId(2),
        election: JournalId(3),
    };
    let machines = (1..=5).map(|n| (id(n), socket(n)));
    let plan = Plan::new(ids, machines, WriteLimits::DEFAULT).expect("a plan");
    Cell::formed(&plan).describe(booking)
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
        writers: WriterMode::Single,
        shape: Shape::CELL,
        nodes: Seats {
            members: members.map(node).into(),
            spares: [node(spare)].into(),
        },
        matchmakers: Seats {
            members: three.map(matchmaker).into(),
            spares: [fourth, spare].map(matchmaker).into(),
        },
        controllers: three.map(|n| (NodeId(20 + u64::from(n)), id(n))).into(),
        places: places(members),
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
    }
}

fn tenant(name: &str) -> TenantName {
    TenantName::new(name).expect("a name")
}

fn name(name: &str) -> JournalName {
    JournalName::new(name).expect("a name")
}

/// Everything answers.
fn well() -> Facts {
    let acme = BTreeMap::from([
        (name("orders"), journal([1, 2, 3, 5], 4)),
        (name("users"), journal([1, 4, 5, 2], 3)),
    ]);
    let bank = BTreeMap::from([(name("ledger"), journal([2, 3, 5, 1], 4))]);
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
        asked: (1..=5).map(|n| (socket(n), Asked::Is(id(n)))).collect(),
        machines: Some((1..=5).map(machine).collect()),
        controller: Some(ControllerFact {
            socket: socket(2),
            health: (1..=5).map(|n| (id(n), Health::Answers)).collect(),
            lost: BTreeSet::new(),
        }),
        named: Controller::None,
        control: journal([1, 2, 3, 5], 4),
        election: journal([1, 2, 3, 5], 4),
        tenants: Some(BTreeMap::from([
            (tenant("acme"), Some(acme)),
            (tenant("bank"), Some(bank)),
        ])),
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
    journals.get_mut(&name("users")).expect("users")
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

/// The text after the sections.
fn ending(facts: &Facts) -> String {
    let report = report(facts);
    let text = print(&report);
    let ending = &text[text.find("The cell is").expect("a sentence")..];
    // The exit code and the text agree.
    let available = ending.starts_with("The cell is available.");
    assert_eq!(report.is_available(), available, "{text}");
    ending.to_owned()
}

/// The value of a line of the sections.
fn value(facts: &Facts, title: &str) -> String {
    let text = print(&report(facts));
    let mut lines = text.lines().filter_map(|line| line.split_once(" - "));
    let line = lines.find(|(name, _)| name.trim() == title);
    line.expect("a line").1.to_owned()
}

#[test]
fn status_of_a_cell_with_one_dead_machine() {
    let mut facts = well();
    kill(&mut facts, 4);
    let expected = "\
Configuration:
  Members per journal    - 4 (grid 2 x 2)
  Spares per journal     - up to 2

Cell:
  Id                     - 00000000000000ce
  Universe               - 0000000000000a11
  Machines               - 5 (1 does not answer)
  Controller             - 10.0.0.2:4500
  Fault tolerance        - 0 machines

Journals:
  Tenants                - 2
  Count                  - 3, and 2 of the cell
  Health                 - Healing (1 journal has a member that is down)
  Fewest spares left     - 0

The cell is available. 1 journal has a replica or an unbatcher that is down: some writes are slow. 1 machine needs attention:
  10.0.0.4:4500 does not answer
";
    assert_eq!(print(&report(&facts)), expected);
}

#[test]
fn details_of_a_cell_with_one_dead_machine() {
    let mut facts = well();
    kill(&mut facts, 4);
    let text = print_details(&report(&facts));
    let summary = print(&report(&facts));
    let (sections, sentences) = summary.split_once("\nThe cell").expect("a sentence");
    let expected = format!(
        "{sections}
Machines:
  10.0.0.1:4500   answers           5 members   0 spares
  10.0.0.2:4500   answers           5 members   0 spares   controller
  10.0.0.3:4500   answers           4 members   1 spare
  10.0.0.4:4500   does not answer   1 member    4 spares
  10.0.0.5:4500   answers           5 members   0 spares

Journals:
  (cell)/control    healthy   members 10.0.0.1:4500, 10.0.0.2:4500, 10.0.0.3:4500, 10.0.0.5:4500   spares 0
  (cell)/election   healthy   members 10.0.0.1:4500, 10.0.0.2:4500, 10.0.0.3:4500, 10.0.0.5:4500   spares 0
  acme/orders       healthy   members 10.0.0.1:4500, 10.0.0.2:4500, 10.0.0.3:4500, 10.0.0.5:4500   spares 0
  acme/users        healing   members 10.0.0.1:4500, 10.0.0.2:4500, 10.0.0.4:4500, 10.0.0.5:4500   spares 1   down: replica, proxy leader, batcher, unbatcher
  bank/ledger       healthy   members 10.0.0.1:4500, 10.0.0.2:4500, 10.0.0.3:4500, 10.0.0.5:4500   spares 0

The cell{sentences}"
    );
    assert_eq!(text, expected);
}

#[test]
fn a_cell_that_is_well() {
    let facts = well();
    assert_eq!(value(&facts, "Machines"), "5");
    assert_eq!(value(&facts, "Health"), "Healthy");
    assert_eq!(value(&facts, "Fault tolerance"), "1 machine");
    assert_eq!(value(&facts, "Fewest spares left"), "1");
    assert_eq!(ending(&facts), "The cell is available.\n");
}

#[test]
fn the_controller_gives_the_state_of_a_machine() {
    let mut facts = well();
    set_health(&mut facts, 3, Health::Silent);
    set_health(&mut facts, 4, Health::Unknown);
    let controller = facts.controller.as_mut().expect("a controller");
    controller.health.remove(&id(5));
    let report = report(&facts);
    assert_eq!(machine(&report, 1), MachineState::Answers);
    assert_eq!(machine(&report, 3), MachineState::Silent);
    // Control: the health "unknown" never prints as "answers".
    assert_eq!(machine(&report, 4), MachineState::Unknown);
    assert_eq!(machine(&report, 5), MachineState::Unknown);
    assert_eq!(
        value(&facts, "Machines"),
        "5 (1 does not answer, 2 unknown)"
    );
    let text = print_details(&report);
    assert!(text.contains("  10.0.0.4:4500   unknown "), "{text}");
    assert!(
        text.contains("\n  it is not known if 10.0.0.4:4500 answers\n"),
        "{text}"
    );
}

#[test]
fn a_machine_that_did_not_answer_the_tool_never_answers() {
    let mut facts = well();
    facts.asked.insert(socket(4), Asked::Silent);
    assert_eq!(machine(&report(&facts), 4), MachineState::Unknown);
    assert_eq!(
        state(&facts, "acme/users"),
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
    assert_eq!(state(&facts, "(cell)/control"), JournalState::Unknown);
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
        assert_eq!(state(&facts, "acme/users"), healing);
        assert_eq!(value(&facts, "Machines"), "5 (1 not registered)");
        let new = "10.0.0.4:4500 is a new machine, not registered\n";
        assert!(print(&now).contains(new), "{}", print(&now));
        let row = "  10.0.0.4:4500   new machine, not registered\n";
        assert!(print_details(&now).contains(row), "{}", print_details(&now));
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
    assert_eq!(
        value(&facts, "Controller"),
        "10.0.0.2:4500 (does not answer)"
    );
    let text = print(&report(&facts));
    let wait = "The cell is available. The controller does not answer: a create can wait.\n";
    assert!(text.contains(wait), "{text}");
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
    assert_eq!(value(&facts, "Machines"), "5");
    assert_eq!(
        state(&facts, "acme/users"),
        JournalState::Healing(Healing::Silent)
    );
    assert_eq!(line(&report(&facts), "acme/orders").spares, Some(0));
    let lines = report(&facts).machines.expect("the machines");
    let lost = lines.iter().find(|line| line.state == MachineState::Lost);
    assert_eq!(lost.expect("machine 4").journals, Some((0, 0)));
    let text = print_details(&report(&facts));
    assert!(
        text.contains("  10.0.0.4:4500   answers   0 members   0 spares   controller\n"),
        "{text}"
    );
    // One line for each address, however many disks it lost.
    assert!(!text.contains("lost its disk"), "{text}");
    // The heal takes the one spare node of a journal.
    let warning = "no spare left (those of the cell count): the next machine that loses its disk must join again before they heal.\n";
    let text = ending(&facts);
    let slow = "The cell is available. 1 journal has a replica or an unbatcher that is down: some writes are slow.\n";
    assert!(text.starts_with(slow), "{text}");
    assert!(text.ends_with(warning), "{text}");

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
    assert_eq!(line(&report(&facts), "acme/orders").spares, Some(0));
    let text = ending(&facts);
    assert!(text.ends_with(warning), "{text}");
    // A dead machine that holds no spare changes nothing of that.
    facts.asked.insert(socket(5), Asked::Silent);
    set_health(&mut facts, 7, Health::Silent);
    let text = ending(&facts);
    assert!(text.ends_with(warning), "{text}");
    // One that holds a spare can bring it back.
    kill(&mut facts, 3);
    assert!(!ending(&facts).contains("no spare left"));
}

#[test]
fn status_says_that_too_few_machines_answer_for_a_new_journal() {
    let mut facts = well();
    kill(&mut facts, 4);
    assert!(!ending(&facts).contains("a new journal needs"));
    kill(&mut facts, 5);
    let waits = " A create waits: 3 machines answer, and a new journal needs 4.";
    assert!(ending(&facts).contains(waits), "{}", ending(&facts));
}

#[test]
fn with_no_list_of_machines_the_silent_addresses_still_show() {
    let mut facts = well();
    facts.machines = None;
    kill(&mut facts, 4);
    assert_eq!(value(&facts, "Machines"), "unknown");
    assert_eq!(
        ending(&facts),
        "The cell is available. 1 journal has a replica or an unbatcher that is down: some writes are slow. The list of its machines is unknown. 1 machine needs attention:
  10.0.0.4:4500 does not answer
"
    );
    let text = print_details(&report(&facts));
    assert!(text.contains("\nMachines:\n  unknown\n"), "{text}");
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
    assert_eq!(state(&facts, "acme/users"), JournalState::NoAnswer);
    assert_eq!(
        value(&facts, "Health"),
        "Unknown (1 journal does not answer)"
    );
    assert_eq!(value(&facts, "Fault tolerance"), "unknown");
    assert_eq!(value(&facts, "Fewest spares left"), "unknown");
    assert_eq!(
        ending(&facts),
        "The cell is degraded: 1 journal does not answer.\n"
    );
    let text = print_details(&report(&facts));
    assert!(text.contains("members unknown   spares unknown"), "{text}");
}

#[test]
fn a_member_that_the_description_does_not_hold_is_unknown() {
    let mut facts = well();
    users_now(&mut facts).members[0] = NodeId(77);
    assert_eq!(state(&facts, "acme/users"), JournalState::Unknown);

    let mut facts = well();
    users_now(&mut facts).pool.push(NodeId(77));
    assert_eq!(state(&facts, "acme/users"), JournalState::Unknown);

    let mut facts = well();
    let set = vec![MatchmakerId(11), MatchmakerId(77), MatchmakerId(15)];
    users_now(&mut facts).matchmakers = MatchmakerSet::new(MatchmakerGeneration::default(), set);
    assert_eq!(state(&facts, "acme/users"), JournalState::Unknown);
    assert_eq!(
        ending(&facts),
        "The cell is degraded: the state of 1 journal is unknown.\n"
    );
}

#[test]
fn a_journal_in_a_move_heals() {
    let mut facts = well();
    users_now(&mut facts).moving = true;
    assert_eq!(
        state(&facts, "acme/users"),
        JournalState::Healing(Healing::Moving)
    );
    assert_eq!(
        value(&facts, "Health"),
        "Healing (1 journal changes its members)"
    );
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
    assert_eq!(line(&report, "acme/users").tolerance, None);
    assert_eq!(value(&facts, "Fault tolerance"), "unknown");
}

#[test]
fn a_journal_with_a_dead_matchmaker_heals() {
    let mut facts = well();
    // The nodes left machine 4, and the matchmakers did not yet.
    users_now(&mut facts).members = vec![NodeId(1), NodeId(3), NodeId(5), NodeId(2)];
    kill(&mut facts, 4);
    let report = report(&facts);
    let users = line(&report, "acme/users");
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
    assert_eq!(state(&facts, "acme/users"), JournalState::CannotHeal);
    let health = value(&facts, "Health");
    assert_eq!(
        health,
        "Cannot heal (5 journals cannot change their members)"
    );
    let text = print_details(&report(&facts));
    assert!(
        text.contains("acme/users        cannot heal   members"),
        "{text}"
    );

    // A move is under way: the target can hold the last spare already.
    users_now(&mut facts).moving = true;
    let healing = JournalState::Healing(Healing::Silent);
    assert_eq!(state(&facts, "acme/users"), healing);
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
    let users = line(&report_now, "acme/users");
    assert_eq!(
        (users.state, users.spares),
        (JournalState::Healthy, Some(0))
    );
    assert_eq!(users.tolerance, Some(1));

    kill(&mut facts, 4);
    assert_eq!(state(&facts, "acme/users"), JournalState::CannotHeal);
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
    assert_eq!(state(&facts, "acme/users"), JournalState::Healthy);

    set_health(&mut facts, 4, Health::Unknown);
    let healing = JournalState::Healing(Healing::Unknown);
    assert_eq!(state(&facts, "acme/users"), healing);

    kill(&mut facts, 4);
    let now = report(&facts);
    let users_now = line(&now, "acme/users");
    assert_eq!(users_now.state, JournalState::Short);
    assert_eq!(users_now.down, IndexRole::ALL.into());
    // Two of three replicas are left: one more, and no move ends.
    assert_eq!(users_now.tolerance, Some(0));
    assert_eq!(
        value(&facts, "Health"),
        "Short (1 journal has a task that is down, and no spare for it)"
    );
    let text = print_details(&now);
    assert!(
        text.contains("acme/users        short     members"),
        "{text}"
    );

    // The state of the machine of a second replica is unknown.
    set_health(&mut facts, 2, Health::Unknown);
    let unknown = JournalState::Healing(Healing::Unknown);
    assert_eq!(state(&facts, "acme/users"), unknown);
    set_health(&mut facts, 2, Health::Answers);

    // A move goes on with two replicas.
    users(&mut facts).members.as_mut().expect("members").moving = true;
    let healing = JournalState::Healing(Healing::Moving);
    assert_eq!(state(&facts, "acme/users"), healing);
}

#[test]
fn a_journal_with_one_replica_left_cannot_heal() {
    let mut facts = well();
    only_index_tasks_on_four(&mut facts);
    kill(&mut facts, 4);
    lose(&mut facts, Role::Replica(1));
    assert_eq!(state(&facts, "acme/users"), JournalState::CannotHeal);
    // A move does not end either.
    users(&mut facts).members.as_mut().expect("members").moving = true;
    assert_eq!(state(&facts, "acme/users"), JournalState::CannotHeal);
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
            assert_ne!(state(&facts, "acme/users"), JournalState::Unavailable);
            lose(&mut facts, role(index));
        }
        let now = report(&facts);
        let users = line(&now, "acme/users");
        assert_eq!(users.state, JournalState::Unavailable, "{role:?}");
        assert_eq!(users.tolerance, Some(0));
    }
}

#[test]
fn a_member_that_lost_its_store_does_not_answer() {
    let mut facts = well();
    lose(&mut facts, Role::Node(NodeId(4)));
    let report_now = report(&facts);
    let users = line(&report_now, "acme/users");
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
    assert_eq!(state(&facts, "acme/users"), JournalState::Healthy);
    lose(&mut facts, Role::Matchmaker(MatchmakerId(14)));
    assert_eq!(state(&facts, "acme/users"), JournalState::CannotHeal);
}

#[test]
fn a_journal_with_no_quorum_is_unavailable() {
    let mut facts = well();
    kill(&mut facts, 4);
    kill(&mut facts, 5);
    let report = report(&facts);
    assert_eq!(line(&report, "acme/users").state, JournalState::Unavailable);
    assert_eq!(report.tolerance, Some(0));
    assert_eq!(
        value(&facts, "Health"),
        "Unavailable (1 journal does not answer)"
    );
    assert_eq!(
        ending(&facts),
        "The cell is degraded: 1 journal does not answer. A create waits: 3 machines answer, and a new journal needs 4. 1 journal has a replica or an unbatcher that is down: some writes are slow. 2 machines need attention:
  10.0.0.4:4500 does not answer
  10.0.0.5:4500 does not answer
"
    );
}

#[test]
fn the_health_and_the_last_sentence_count_the_same_journals() {
    // One journal has too few members that answer, and no leader of another one
    // answered.
    let mut facts = well();
    kill(&mut facts, 4);
    kill(&mut facts, 5);
    facts.election = JournalFact {
        silent: true,
        ..JournalFact::default()
    };
    let said = "2 journals do not answer";
    assert_eq!(value(&facts, "Health"), format!("Unavailable ({said})"));
    let sentence = format!("The cell is degraded: {said}.");
    assert!(ending(&facts).starts_with(&sentence), "{}", ending(&facts));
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
    assert_eq!(value(&facts, "Machines"), "5 (5 unknown)");
}

#[test]
fn the_fault_tolerance_is_the_one_of_the_weakest_journal() {
    // Control: machine 4 is only a spare of the control journal, so that
    // journal alone would say one machine.
    let mut facts = well();
    kill(&mut facts, 4);
    let report = report(&facts);
    assert_eq!(line(&report, "(cell)/control").tolerance, Some(1));
    assert_eq!(report.tolerance, Some(0));
}

#[test]
fn a_journal_of_the_cell_counts_as_every_other_one() {
    let mut facts = well();
    (facts.election.members, facts.election.silent) = (None, true);
    assert_eq!(value(&facts, "Fault tolerance"), "unknown");
    assert_eq!(value(&facts, "Count"), "3, and 2 of the cell");
    assert_eq!(
        ending(&facts),
        "The cell is degraded: 1 journal does not answer.\n"
    );
}

#[test]
fn a_list_that_no_machine_gave_is_never_an_available_cell() {
    let mut no_tenants = well();
    no_tenants.tenants = None;
    assert_eq!(value(&no_tenants, "Tenants"), "unknown");
    let mut no_journals = well();
    let tenants = no_journals.tenants.as_mut().expect("the tenants");
    tenants.insert(tenant("bank"), None);
    assert_eq!(value(&no_journals, "Tenants"), "2");
    for facts in [no_tenants, no_journals] {
        for title in ["Count", "Fault tolerance", "Fewest spares left"] {
            assert_eq!(value(&facts, title), "unknown", "{title}");
        }
        assert_eq!(value(&facts, "Health"), "Unknown");
        assert_eq!(
            ending(&facts),
            "The cell is degraded: the list of its journals is unknown.\n"
        );
        let text = print_details(&report(&facts));
        assert!(
            text.contains("  the list of the journals is unknown\n"),
            "{text}"
        );
        assert!(text.contains("members unknown   spares unknown"), "{text}");
    }
}

#[test]
fn a_cell_with_no_controller_says_what_still_works() {
    let mut facts = well();
    facts.controller = None;
    assert_eq!(value(&facts, "Controller"), "none");
    assert_eq!(
        ending(&facts),
        "The cell is available. The cell has no controller: the journals answer, and a create \
         does not.\n"
    );
    *users(&mut facts) = JournalFact {
        members: None,
        silent: true,
        ..users(&mut facts).clone()
    };
    assert_eq!(
        ending(&facts),
        "The cell is degraded: 1 journal does not answer. The cell has no controller: a create \
         does not answer.\n"
    );
}

#[test]
fn a_journal_that_nobody_asked_is_unknown() {
    let mut facts = well();
    *users(&mut facts) = JournalFact::default();
    assert_eq!(state(&facts, "acme/users"), JournalState::Unknown);
    assert_eq!(value(&facts, "Health"), "Unknown (the state of 1 journal)");
    assert_eq!(
        ending(&facts),
        "The cell is degraded: the state of 1 journal is unknown.\n"
    );
}

/// The address `n`, which another cell has.
fn move_away(facts: &mut Facts, n: u8) {
    let other = Asked::OtherCell(CellId(0xCF));
    facts.asked.insert(socket(n), other);
}

#[test]
fn an_address_of_another_cell_is_no_dead_machine() {
    let mut facts = well();
    for (n, who) in [(6, "1 address is"), (7, "2 addresses are")] {
        move_away(&mut facts, n);
        let lines = (6..=n).map(|n| format!("  10.0.0.{n}:4500 is in the cell 00000000000000cf\n"));
        let expected = format!("{who} in another cell:\n{}", lines.collect::<String>());
        let ending = ending(&facts);
        assert!(ending.starts_with("The cell is available."), "{ending}");
        assert!(ending.ends_with(&expected), "{ending}");
        assert!(!ending.contains("does not answer"), "{ending}");
    }
}

#[test]
fn a_dead_cell_beside_another_cell() {
    let mut facts = Facts {
        cell: Some(CellId(0xCE)),
        ..dead(1..=2)
    };
    move_away(&mut facts, 2);
    let other = "1 address is in another cell:\n  10.0.0.2:4500 is in the cell 00000000000000cf\n";
    let expected = format!(
        "The cell 00000000000000ce is unavailable. No machine answered:\n  10.0.0.1:4500\n{other}"
    );
    assert_eq!(print(&report(&facts)), expected);
    facts.asked.remove(&socket(1));
    let expected = format!(
        "The cell 00000000000000ce is unavailable. None of its machines was asked.\n{other}"
    );
    assert_eq!(print(&report(&facts)), expected);
}

/// A cell where no machine of `asked` answers.
fn dead(asked: RangeInclusive<u8>) -> Facts {
    Facts {
        cell: None,
        universe: None,
        asked: asked.map(|n| (socket(n), Asked::Silent)).collect(),
        machines: None,
        controller: None,
        named: Controller::Unknown,
        control: JournalFact::default(),
        election: JournalFact::default(),
        tenants: None,
    }
}

#[test]
fn a_dead_cell_has_no_good_value() {
    let facts = dead(1..=2);
    // Nothing of the tool itself, such as the shape of a new journal, prints as
    // if the cell had said it.
    let text = "The cell is unavailable. No machine answered:\n  10.0.0.1:4500\n  10.0.0.2:4500\n";
    let report = report(&facts);
    assert_eq!(print(&report), text);
    assert_eq!(print_details(&report), text);
    assert!(!report.is_available());
}

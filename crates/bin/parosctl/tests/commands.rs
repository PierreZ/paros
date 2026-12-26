//! Each command as a person types it, what it prints, and what the command
//! line refuses. The commands run against a cell in `tests/client/` of
//! parosd.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use clap::error::ErrorKind;
use clap::{CommandFactory, Parser};
use paros_client::{Formed, MachineId, Seq, TenantId, TenantName, Value, WriteLimits};
use paros_consensus::journal::JournalId;
use paros_consensus::membership::QuorumSystem;
use paros_control::cell::{Cell, CellId, CellIds, IndexRole, Plan, Shape, UniverseId};
use parosctl::data::{committed, escaped, lines};
use parosctl::show::{Writer, show};
use parosctl::status::Asked;
use parosctl::{Cli, Command, Details, JournalPath, Range, Reach, TenantCommand, formed, numbered};

fn parse(line: &str) -> Result<Cli, ErrorKind> {
    Cli::try_parse_from(line.split(' ')).map_err(|error| error.kind())
}

fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

fn path(text: &str) -> JournalPath {
    text.parse().expect("a path")
}

/// A cell of `count` machines.
fn cell(count: u8) -> Cell {
    let machines = (1..=count).map(|n| (MachineId(u64::from(n)), socket(n)));
    let ids = CellIds {
        universe: UniverseId(0x0A11),
        cell: CellId(0xCE),
        tenant: TenantId(1),
        control: JournalId(2),
        election: JournalId(3),
    };
    let plan = Plan::new(ids, machines, WriteLimits::DEFAULT);
    Cell::formed(&plan.expect("a plan"))
}

/// Each machine of `cell` answers, and says its id.
fn all_answer(cell: &Cell) -> BTreeMap<SocketAddr, Asked> {
    let machines = cell.machines().iter();
    let asked = machines.map(|(id, machine)| (machine.socket, Asked::Is(*id)));
    asked.collect()
}

/// What `show acme/orders` prints for the first journal of a cell of
/// `count` machines.
fn shown(count: u8) -> String {
    let cell = cell(count);
    show(
        &path("acme/orders"),
        &cell.describe(cell.control()),
        Writer::Everyone,
        &all_answer(&cell),
    )
}

#[test]
fn the_definition_is_sound() {
    Cli::command().debug_assert();
}

#[test]
fn a_person_types_a_command() {
    let acme = || TenantName::new("acme").expect("a name");
    let journal = || path("acme/orders");
    for (line, command) in [
        (
            "tenant create acme",
            Command::Tenant(TenantCommand::Create { name: acme() }),
        ),
        ("init", Command::Init),
        ("tenant list", Command::Tenant(TenantCommand::List)),
        ("create acme/orders", Command::Create { journal: journal() }),
        ("list acme", Command::List { tenant: acme() }),
        ("show acme/orders", Command::Show { journal: journal() }),
        (
            "write acme/orders one -- -two",
            Command::Write {
                journal: journal(),
                records: vec!["one".to_owned(), "-two".to_owned()],
            },
        ),
        ("claim acme/orders", Command::Claim { journal: journal() }),
        (
            "release acme/orders",
            Command::Release { journal: journal() },
        ),
        (
            "read acme/orders",
            Command::Read {
                journal: journal(),
                range: Range::default(),
            },
        ),
        (
            "read acme/orders --from 4",
            Command::Read {
                journal: journal(),
                range: Range {
                    from: Some(4),
                    ..Range::default()
                },
            },
        ),
        (
            "read acme/orders --limit 2 --follow",
            Command::Read {
                journal: journal(),
                range: Range {
                    from: None,
                    limit: Some(2),
                    follow: true,
                },
            },
        ),
        (
            "write acme/orders",
            Command::Write {
                journal: journal(),
                records: Vec::new(),
            },
        ),
        ("status", Command::Status { details: None }),
        (
            "status details",
            Command::Status {
                details: Some(Details::Details),
            },
        ),
    ] {
        let line = format!("parosctl --cell 10.0.1.1:4500,10.0.1.2:4500 {line}");
        let machines = vec![socket(1), socket(2)];
        let listen = None;
        let reach = Reach {
            machines,
            cell_id: None,
            listen,
        };
        let cli = Cli {
            reach,
            timeout: Duration::from_secs(30),
            command,
        };
        assert_eq!(parse(&line), Ok(cli), "{line}");
    }
}

#[test]
fn the_time_limit_can_come_after_the_command() {
    for line in [
        "parosctl --cell 10.0.1.1:4500 --timeout 7 list acme",
        "parosctl --cell 10.0.1.1:4500 list acme --timeout 7",
        "parosctl --cell 10.0.1.1:4500 tenant list --timeout 7",
    ] {
        let limit = parse(line).map(|cli| cli.timeout);
        assert_eq!(limit, Ok(Duration::from_secs(7)), "{line}");
    }
}

#[test]
fn a_person_gives_a_time_limit() {
    let limit = |text: &str| {
        let line = format!("parosctl --cell 10.0.1.1:4500 --timeout {text} init");
        parse(&line).map(|cli| cli.timeout)
    };
    assert_eq!(limit("5"), Ok(Duration::from_secs(5)));
    for bad in ["0", "86401", "1.5", "x"] {
        assert_eq!(limit(bad), Err(ErrorKind::ValueValidation), "{bad}");
    }
}

#[test]
fn a_bad_line_is_refused() {
    for (line, kind) in [
        ("--cell machine-1 tenant list", ErrorKind::ValueValidation),
        (
            "--cell 10.0.1.1:4500 create",
            ErrorKind::MissingRequiredArgument,
        ),
        (
            "--cell 10.0.1.1:4500 create orders",
            ErrorKind::ValueValidation,
        ),
        (
            "--cell 10.0.1.1:4500 create a/b/c",
            ErrorKind::ValueValidation,
        ),
        (
            "--cell 10.0.1.1:4500 read acme/orders --limit 0",
            ErrorKind::ValueValidation,
        ),
        ("status", ErrorKind::MissingRequiredArgument),
        ("--version", ErrorKind::DisplayVersion),
        ("help write", ErrorKind::DisplayHelp),
        (
            "--cell 10.0.1.1:4500 read acme/orders --from -1",
            ErrorKind::UnknownArgument,
        ),
        (
            "--cell 10.0.1.1:4500 tenant create a/b",
            ErrorKind::ValueValidation,
        ),
        (
            "--cell 10.0.1.1:4500 delete a",
            ErrorKind::InvalidSubcommand,
        ),
    ] {
        assert_eq!(parse(&format!("parosctl {line}")), Err(kind), "{line}");
    }
}

#[test]
fn init_prints_one_line_for_each_machine() {
    let machines = [(socket(1), Formed::Ready), (socket(2), Formed::LostItsDisk)];
    let expected = "Machines:
  10.0.1.1:4500          - ready
  10.0.1.2:4500          - a new machine since it lost its disk

The cell is ready
";
    assert_eq!(formed(&machines), expected);
}

#[test]
fn a_list_numbers_its_names() {
    assert_eq!(numbered(std::iter::empty::<&str>()), None);
    let names = ["acme/bills", "acme/orders"].map(path);
    let text = numbered(names.iter());
    assert_eq!(text.as_deref(), Some("  1. acme/bills\n  2. acme/orders\n"));
}

#[test]
fn show_prints_the_machines() {
    let expected = "Journal `acme/orders':
  Writer                 - everyone
  Tolerates              - 1 lost machine
  Acceptor grid (2 x 2)  - row 1: 10.0.1.1:4500, 10.0.1.2:4500
                           row 2: 10.0.1.3:4500, 10.0.1.4:4500
  Spare nodes            - none
  Matchmakers            - 10.0.1.1:4500, 10.0.1.2:4500, 10.0.1.3:4500
  Spare matchmakers      - 10.0.1.4:4500
  Controllers            - 10.0.1.1:4500, 10.0.1.2:4500, 10.0.1.3:4500
  Replicas               - 10.0.1.4:4500, 10.0.1.3:4500, 10.0.1.2:4500
  Proxy leaders          - 10.0.1.1:4500, 10.0.1.4:4500, 10.0.1.2:4500
  Batchers               - 10.0.1.1:4500, 10.0.1.3:4500, 10.0.1.4:4500
  Unbatchers             - 10.0.1.1:4500, 10.0.1.2:4500, 10.0.1.3:4500

By machine:
  10.0.1.1:4500          - node, matchmaker, controller, proxy leader, batcher, unbatcher
  10.0.1.2:4500          - node, matchmaker, controller, replica, proxy leader, unbatcher
  10.0.1.3:4500          - node, matchmaker, controller, replica, batcher, unbatcher
  10.0.1.4:4500          - node, spare matchmaker, replica, proxy leader, batcher

The grid and the matchmakers are the first ones of the journal. A machine that lost its
disk and joined again is also a spare here. `parosctl status details' prints the nodes
that are its members now.
";
    assert_eq!(shown(4), expected);
    let text = shown(6);
    let spares = text.lines().filter(|line| line.starts_with("  Spare"));
    for line in spares {
        assert_eq!(line.matches(":4500").count(), 2, "{line}");
    }
}

#[test]
fn show_prints_a_grid_by_row_and_every_role() {
    let cell = cell(5);
    let mut booking = cell.control().clone();
    let shape = Shape::new(QuorumSystem::grid(2, 2));
    let shape = shape.with(IndexRole::Batcher, 2);
    booking.shape = shape.with(IndexRole::Unbatcher, 2);
    let on = [4, 5, 5, 1].map(|n| vec![MachineId(n)]);
    booking.places = booking.shape.index_seats().zip(on).collect();
    let expected = "Journal `acme/orders':
  Writer                 - whoever claimed it
  Tolerates              - 1 lost machine
  Acceptor grid (2 x 2)  - row 1: 10.0.1.1:4500, 10.0.1.2:4500
                           row 2: 10.0.1.3:4500, 10.0.1.4:4500
  Spare nodes            - 10.0.1.5:4500
  Matchmakers            - 10.0.1.1:4500, 10.0.1.2:4500, 10.0.1.3:4500
  Spare matchmakers      - 10.0.1.4:4500, 10.0.1.5:4500
  Controllers            - 10.0.1.1:4500, 10.0.1.2:4500, 10.0.1.3:4500
  Batchers               - 10.0.1.4:4500, 10.0.1.5:4500
  Unbatchers             - 10.0.1.5:4500, 10.0.1.1:4500

By machine:
  10.0.1.1:4500          - node, matchmaker, controller, unbatcher
  10.0.1.2:4500          - node, matchmaker, controller
  10.0.1.3:4500          - node, matchmaker, controller
  10.0.1.4:4500          - node, spare matchmaker, batcher
  10.0.1.5:4500          - spare node, spare matchmaker, batcher, unbatcher

The grid and the matchmakers are the first ones of the journal. A machine that lost its
disk and joined again is also a spare here. `parosctl status details' prints the nodes
that are its members now.
";
    assert_eq!(
        show(
            &path("acme/orders"),
            &cell.describe(&booking),
            Writer::One,
            &all_answer(&cell)
        ),
        expected
    );
}

#[test]
fn show_marks_each_machine_that_does_not_answer_as_itself() {
    let cell = cell(5);
    let asked = [
        (socket(1), Asked::Silent),
        (socket(2), Asked::Is(MachineId(2))),
        (socket(3), Asked::Is(MachineId(9))),
        (socket(4), Asked::Answers),
    ];
    let journal = cell.describe(cell.control());
    let text = show(
        &path("acme/orders"),
        &journal,
        Writer::Unknown,
        &asked.into(),
    );
    let says = |n: u8| {
        let start = format!("  {}          - ", socket(n));
        let line = text.lines().find_map(|line| line.strip_prefix(&start));
        line.expect("a line for each machine").to_owned()
    };
    assert!(says(1).ends_with(" (does not answer)"), "{text}");
    assert!(!says(2).contains('('), "{text}");
    let new = " (new machine, not registered)";
    assert!(says(3).ends_with(new), "{text}");
    // A machine that said no id can be a new one, and nobody asked machine 5.
    assert!(says(4).ends_with(" (unknown)"), "{text}");
    assert!(says(5).ends_with(" (unknown)"), "{text}");
}

#[test]
fn write_prints_where_the_records_are() {
    assert_eq!(committed(Seq(0), 1), "Committed (position 0)\n");
    assert_eq!(committed(Seq(4), 3), "Committed (positions 4 to 6)\n");
}

#[test]
fn read_prints_one_line_for_each_record() {
    let records: [&[u8]; 4] = [b"one two", b"", b"a\nb\\n", b"\x00~\x7f\xff"];
    let expected = "one two\n\na\\x0ab\\\\n\n\\x00~\\x7f\\xff\n";
    assert_eq!(lines(&records.map(Value::from)), expected);
    assert_eq!(escaped("é\u{9f}€".as_bytes()), "é\\xc2\\x9f€");
    assert_eq!(escaped(b"\xe2\x82a"), "\\xe2\\x82a");
}

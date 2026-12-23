//! Each command as a person types it, what it prints, and what the command
//! line refuses. The commands run against a cell in the example `cell_sim`
//! of parosd.

use std::net::SocketAddr;
use std::time::Duration;

use clap::error::ErrorKind;
use clap::{CommandFactory, Parser};
use paros_client::{Formed, MachineId, Seq, TenantId, TenantName, Value, WriteLimits};
use paros_consensus::journal::JournalId;
use paros_control::cell::{Cell, CellIds, Plan};
use parosctl::data::{committed, escaped, lines};
use parosctl::{Cli, Command, JournalPath, Reach, TenantCommand, formed, numbered, show};

fn parse(line: &str) -> Result<Cli, ErrorKind> {
    Cli::try_parse_from(line.split(' ')).map_err(|error| error.kind())
}

fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

fn path(text: &str) -> JournalPath {
    text.parse().expect("a path")
}

/// What `show acme/orders` prints for the first journal of a cell of
/// `count` machines.
fn shown(count: u8) -> String {
    let machines = (1..=count).map(|n| (MachineId(u64::from(n)), socket(n)));
    let ids = CellIds {
        tenant: TenantId(1),
        control: JournalId(2),
        election: JournalId(3),
    };
    let plan = Plan::new(ids, machines, WriteLimits::DEFAULT);
    let cell = Cell::formed(&plan.expect("a plan"));
    show(&path("acme/orders"), &cell.describe(cell.control()))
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
        (
            "read acme/orders",
            Command::Read {
                journal: journal(),
                from: None,
            },
        ),
        (
            "read acme/orders --from 4",
            Command::Read {
                journal: journal(),
                from: Some(4),
            },
        ),
    ] {
        let line = format!("parosctl --cell 10.0.1.1:4500,10.0.1.2:4500 {line}");
        let machines = vec![socket(1), socket(2)];
        let listen = "127.0.0.1:0".parse().expect("an address");
        let reach = Reach { machines, listen };
        let cli = Cli {
            reach,
            timeout: Duration::from_secs(30),
            command,
        };
        assert_eq!(parse(&line), Ok(cli), "{line}");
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
            "--cell 10.0.1.1:4500 write acme/orders",
            ErrorKind::MissingRequiredArgument,
        ),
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
  10.0.1.2:4500          - lost its disk, not in the cell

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
    let three = "10.0.1.1:4500, 10.0.1.2:4500, 10.0.1.3:4500";
    let expected = format!(
        "Journal `acme/orders':
  Nodes                  - {three}
  Spare nodes            - none
  Matchmakers            - {three}
  Spare matchmakers      - none
  Controllers            - {three}

The cell booked these machines when it created the journal.
"
    );
    assert_eq!(shown(3), expected);
    let spares = shown(5);
    let spares = spares.lines().filter(|line| line.contains("Spare"));
    for line in spares {
        assert_eq!(line.matches(":4500").count(), 2, "{line}");
    }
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
    assert_eq!(escaped("é".as_bytes()), "\\xc3\\xa9");
}

//! Each command as a person types it, what it prints, and what the command
//! line refuses. The commands run against a cell in the example `cell_sim`
//! of parosd.

use std::net::SocketAddr;

use clap::error::ErrorKind;
use clap::{CommandFactory, Parser};
use paros_client::{JournalId, JournalName, MachineId, RequestId, WriteLimits};
use paros_control::cell::{self, Cell, Creation, Plan};
use parosctl::{Cli, Command, Reach, list, show};

fn parse(line: &str) -> Result<Cli, ErrorKind> {
    Cli::try_parse_from(line.split(' ')).map_err(|error| error.kind())
}

fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

fn name(text: &str) -> JournalName {
    JournalName::new(text).expect("a name")
}

/// What `show orders` prints in a cell of `count` machines.
fn shown(count: u8) -> String {
    let machines = (1..=count).map(|n| (MachineId(u64::from(n)), socket(n)));
    let cell = Cell::formed(&Plan::new(machines, WriteLimits::DEFAULT).expect("a plan"));
    let name = name("orders");
    let Ok(Creation::Write(cell::Command::Create { booking, .. })) =
        cell.create(&name, RequestId(1))
    else {
        panic!("a new name");
    };
    show(&name, &cell.describe(&booking))
}

#[test]
fn the_definition_is_sound() {
    Cli::command().debug_assert();
}

#[test]
fn a_person_types_a_command() {
    let orders = || name("orders");
    for (line, command) in [
        ("create orders", Command::Create { name: orders() }),
        ("list", Command::List),
        ("show orders", Command::Show { name: orders() }),
    ] {
        let line = format!("parosctl --cell 10.0.1.1:4500,10.0.1.2:4500 {line}");
        let machines = vec![socket(1), socket(2)];
        let reach = Reach { machines };
        assert_eq!(parse(&line), Ok(Cli { reach, command }), "{line}");
    }
}

#[test]
fn a_bad_line_is_refused() {
    for (line, kind) in [
        ("--cell machine-1 list", ErrorKind::ValueValidation),
        (
            "--cell 10.0.1.1:4500 create",
            ErrorKind::MissingRequiredArgument,
        ),
        (
            "--cell 10.0.1.1:4500 create a/b",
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
fn list_prints_the_names() {
    assert_eq!(list(&[]), "The cell has no journals\n");
    let journals = [
        (name("bills"), JournalId(15)),
        (name("orders"), JournalId(1)),
    ];
    assert_eq!(list(&journals), "  1. bills\n  2. orders\n");
}

#[test]
fn show_prints_the_machines() {
    let three = "10.0.1.1:4500, 10.0.1.2:4500, 10.0.1.3:4500";
    let expected = format!(
        "Journal `orders':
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

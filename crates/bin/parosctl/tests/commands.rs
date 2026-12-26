//! Each command as a person types it, what it prints, and what the command
//! line refuses. The commands run against a cell in `tests/client/` of
//! parosd.

use std::net::SocketAddr;
use std::time::Duration;

use clap::error::ErrorKind;
use clap::{CommandFactory, Parser};
use clap_complete::Shell;
use paros_client::{CellId, Formed, Seq, TenantName, Value};
use parosctl::data::{committed, escaped, lines, numbered, objects};
use parosctl::program::Error;
use parosctl::{
    CellCommand, Cli, Command, CommandError, JournalCommand, JournalPath, Level, NoCell, Range,
    Reach, TenantCommand, completion, formed,
};
use serde_json::json;

fn parse(line: &str) -> Result<Cli, ErrorKind> {
    Cli::try_parse_from(line.split(' ')).map_err(|error| error.kind())
}

fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

fn path(text: &str) -> JournalPath {
    text.parse().expect("a path")
}

#[test]
fn the_definition_is_sound() {
    Cli::command().debug_assert();
}

#[test]
fn a_person_types_a_command() {
    let acme = || TenantName::new("acme").expect("a name");
    let journal = || path("acme/default/orders");
    let read = |range| {
        Command::Journal(JournalCommand::Read {
            journal: journal(),
            range,
        })
    };
    let write = |records: &[&str]| {
        Command::Journal(JournalCommand::Write {
            journal: journal(),
            records: records.iter().map(ToString::to_string).collect(),
        })
    };
    for (line, command) in [
        ("cell init", Command::Cell(CellCommand::Init)),
        (
            "tenant create acme",
            Command::Tenant(TenantCommand::Create { name: acme() }),
        ),
        ("tenant list", Command::Tenant(TenantCommand::List)),
        (
            "journal claim acme/default/orders",
            Command::Journal(JournalCommand::Claim { journal: journal() }),
        ),
        (
            "journal release acme/default/orders",
            Command::Journal(JournalCommand::Release { journal: journal() }),
        ),
        (
            "journal create acme/default/orders",
            Command::Journal(JournalCommand::Create { journal: journal() }),
        ),
        (
            "journal list acme",
            Command::Journal(JournalCommand::List { tenant: acme() }),
        ),
        (
            "journal write acme/default/orders one -- -two",
            write(&["one", "-two"]),
        ),
        ("journal write acme/default/orders", write(&[])),
        ("journal read acme/default/orders", read(Range::default())),
        (
            "journal read acme/default/orders --from 4",
            read(Range {
                from: Some(4),
                ..Range::default()
            }),
        ),
        (
            "journal read acme/default/orders --limit 2 --follow",
            read(Range {
                from: None,
                limit: Some(2),
                follow: true,
            }),
        ),
        ("status universe", Command::Status(Level::Universe)),
        ("status cell", Command::Status(Level::Cell)),
        (
            "status node 10.0.1.2:4500",
            Command::Status(Level::Node { node: socket(2) }),
        ),
        (
            "status tenant acme",
            Command::Status(Level::Tenant { tenant: acme() }),
        ),
        (
            "status journal acme/default/orders",
            Command::Status(Level::Journal { journal: journal() }),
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
            json: false,
            command,
        };
        assert_eq!(parse(&line), Ok(cli), "{line}");
    }
}

#[test]
fn an_option_can_come_after_the_command() {
    for line in [
        "parosctl --cell 10.0.1.1:4500 --timeout 7 journal list acme",
        "parosctl --cell 10.0.1.1:4500 journal list acme --timeout 7",
        "parosctl --cell 10.0.1.1:4500 tenant list --timeout 7",
    ] {
        let limit = parse(line).map(|cli| cli.timeout);
        assert_eq!(limit, Ok(Duration::from_secs(7)), "{line}");
    }
    let after = parse("parosctl tenant list --cell 10.0.1.1:4500");
    assert_eq!(after.map(|cli| cli.reach.machines), Ok(vec![socket(1)]));
    for line in ["parosctl --json tenant list", "parosctl tenant list --json"] {
        assert_eq!(parse(line).map(|cli| cli.json), Ok(true), "{line}");
    }
}

#[test]
fn a_person_gives_a_time_limit() {
    let limit = |text: &str| {
        let line = format!("parosctl --cell 10.0.1.1:4500 --timeout {text} cell init");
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
            "--cell 10.0.1.1:4500 journal create",
            ErrorKind::MissingRequiredArgument,
        ),
        (
            "--cell 10.0.1.1:4500 journal create orders",
            ErrorKind::ValueValidation,
        ),
        (
            "--cell 10.0.1.1:4500 journal create acme/orders",
            ErrorKind::ValueValidation,
        ),
        (
            "--cell 10.0.1.1:4500 journal create a/b/c/d",
            ErrorKind::ValueValidation,
        ),
        (
            "--cell 10.0.1.1:4500 journal read acme/default/orders --limit 0",
            ErrorKind::ValueValidation,
        ),
        (
            "status",
            ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand,
        ),
        // The commands with no thing.
        ("init", ErrorKind::InvalidSubcommand),
        ("status details", ErrorKind::InvalidSubcommand),
        ("completion", ErrorKind::MissingRequiredArgument),
        ("--version", ErrorKind::DisplayVersion),
        ("help journal write", ErrorKind::DisplayHelp),
        (
            "--cell 10.0.1.1:4500 journal read acme/default/orders --from -1",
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
fn a_command_with_no_cell_says_how_to_name_one() {
    let cli = parse("parosctl tenant list").expect("a right line");
    assert_eq!(cli.reach.nodes(), Err(NoCell));
    let error = Error::NoCell(NoCell);
    assert_eq!(error.to_string(), "which cell? No node of it is named");
    let hint = error.hint(&cli).expect("a hint");
    assert!(hint.contains("--cell ") && hint.contains("PAROS_CELL="));
}

#[test]
fn the_completion_of_each_shell_knows_the_commands() {
    for shell in [Shell::Bash, Shell::Zsh, Shell::Fish] {
        let text = completion(shell);
        for word in ["parosctl", "journal", "universe", "timeout"] {
            assert!(text.contains(word), "{shell}: {word}");
        }
    }
}

#[test]
fn cell_init_prints_one_line_for_each_node() {
    let nodes = [(socket(1), Formed::Ready), (socket(2), Formed::LostItsDisk)];
    let expected = "\
Cell formed with 2 nodes

NODE           STATE
10.0.1.1:4500  ready
10.0.1.2:4500  new, because it lost its disk
";
    let answer = formed(&nodes);
    assert_eq!(answer.text, expected);
    let two = json!({"node": "10.0.1.2:4500", "lost_its_disk": true});
    assert_eq!(answer.json["nodes"][1], two);
}

#[test]
fn write_prints_where_the_records_are() {
    let one = committed(&path("acme/default/orders"), Seq(0), 1, 12);
    let text = "Journal acme/default/orders: 1 record written, position 0 (12 ms)\n";
    assert_eq!(one.text, text);
    let three = committed(&path("acme/default/orders"), Seq(4), 3, 12);
    let text = "Journal acme/default/orders: 3 records written, positions 4 to 6 (12 ms)\n";
    assert_eq!(three.text, text);
    let json = json!({
        "journal": "acme/default/orders", "records": 3, "first_position": 4, "last_position": 6, "millis": 12,
    });
    assert_eq!(three.json, json);
}

#[test]
fn an_error_names_the_thing_and_the_next_step() {
    let cli = parse("parosctl tenant list").expect("a right line");
    let error = Error::Command(CommandError::NoJournal {
        path: path("acme/default/ordres"),
        near: Some(Box::new(path("acme/default/orders"))),
    });
    let json = json!({"error": {
        "code": "journal_not_found",
        "message": "journal acme/default/ordres does not exist",
        "hint": "Did you mean acme/default/orders?\nSee all: parosctl journal list acme",
        "did_you_mean": "acme/default/orders",
    }});
    assert_eq!(error.json(&cli), json);
    // The same error of a list with an address of another cell.
    let Error::Command(error) = error else {
        unreachable!("it is the error of a command");
    };
    let error = Error::Command(CommandError::AmongOthers {
        error: Box::new(error),
        others: [(([10, 0, 0, 6], 4500).into(), CellId(0xCF))].into(),
    });
    let json = json!({"error": {
        "code": "journal_not_found",
        "message": "journal acme/default/ordres does not exist",
        "hint": "The address 10.0.0.6:4500 is in another cell: 00000000000000cf.\n\
                 Did you mean acme/default/orders?\nSee all: parosctl journal list acme",
        "did_you_mean": "acme/default/orders",
        "in_other_cells": {"10.0.0.6:4500": "00000000000000cf"},
    }});
    assert_eq!(error.json(&cli), json);
}

#[test]
fn a_person_and_a_program_read_positions_too() {
    let records = [&b"one"[..], b"a\nb", b"\xff\x01"].map(Value::from);
    let person = "9         one\n10        a\\x0ab\n11        \\xff\\x01\n";
    assert_eq!(numbered(Seq(9), &records), person);
    let program = objects(Seq(9), &records);
    let program = program.lines().map(|line| line.parse().expect("JSON"));
    let expected = [
        json!({"position": 9, "record": "one"}),
        json!({"position": 10, "record": "a\nb"}),
        json!({"position": 11, "record_hex": "ff01"}),
    ];
    assert_eq!(program.collect::<Vec<serde_json::Value>>(), expected);
}

#[test]
fn read_prints_one_line_for_each_record() {
    let records: [&[u8]; 4] = [b"one two", b"", b"a\nb\\n", b"\x00~\x7f\xff"];
    let expected = "one two\n\na\\x0ab\\\\n\n\\x00~\\x7f\\xff\n";
    assert_eq!(lines(&records.map(Value::from)), expected);
    assert_eq!(escaped("é\u{9f}€".as_bytes()), "é\\xc2\\x9f€");
    assert_eq!(escaped(b"\xe2\x82a"), "\\xe2\\x82a");
}

#[test]
fn a_name_with_no_namespace_says_the_whole_name() {
    let error = |text: &str| {
        let parsed: Result<JournalPath, _> = text.parse();
        parsed.expect_err("no name").to_string()
    };
    let three = "a journal is named tenant/namespace/journal";
    let whole = format!("{three}. Did you mean beta/default/bills?");
    assert_eq!(error("beta/bills"), whole);
    // The tenant of paros has no namespace `default`.
    for text in ["bills", "beta/", "beta/default/bills/a", "paros/control"] {
        assert_eq!(error(text), format!("{three}, as in acme/default/orders"));
    }
}

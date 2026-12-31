//! Each command as a person types it, what it prints, and what the command
//! line refuses. The commands run against a cell in `tests/client/` of
//! parosd.

use std::net::SocketAddr;
use std::time::Duration;

use clap::error::ErrorKind;
use clap::{CommandFactory, Parser};
use clap_complete::Shell;
use paros_client::{CellId, Formed, NamespacePath, Seq, TenantName, UniverseId, Value};
use paros_control::universe::Map;
use paros_protocol::{MachineOf, MachinesReply};
use parosctl::data::{committed, escaped, lines, numbered, objects};
use parosctl::program::Error;
use parosctl::{
    CellCommand, CellReach, Cli, Command, CommandError, JournalCommand, JournalPath, JournalsOf,
    NamespaceCommand, NoNodes, NodeCommand, Range, Reach, TenantCommand, UniverseCommand, cells,
    completion, formed, listed_nodes, misplaced,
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

fn acme() -> TenantName {
    TenantName::new("acme").expect("a name")
}

/// `line` of a person, with two nodes of the universe, is `command`.
fn means(line: &str, command: Command) {
    let line = format!("parosctl --universe 10.0.1.1:4500,10.0.1.2:4500 {line}");
    let machines = vec![socket(1), socket(2)];
    let listen = None;
    let reach = Reach { machines, listen };
    let cli = Cli {
        reach,
        timeout: Duration::from_secs(30),
        json: false,
        command,
    };
    assert_eq!(parse(&line), Ok(cli), "{line}");
}

#[test]
fn a_person_types_a_command_on_a_namespace() {
    let namespace = || NamespacePath::default_of(acme());
    for (line, command) in [
        (
            "namespace create acme/default",
            Command::Namespace(NamespaceCommand::Create {
                namespace: namespace(),
            }),
        ),
        (
            "namespace list acme",
            Command::Namespace(NamespaceCommand::List { tenant: acme() }),
        ),
        (
            "namespace status acme/default",
            Command::Namespace(NamespaceCommand::Status {
                namespace: namespace(),
            }),
        ),
        (
            "journal list acme/default",
            Command::Journal(JournalCommand::List {
                of: JournalsOf::Namespace(namespace()),
            }),
        ),
    ] {
        means(line, command);
    }
    for (name, says) in [
        ("acme", "tenant/namespace, as in acme/billing"),
        ("paros", "tenant/namespace, as in acme/billing"),
        ("a/b/c", "tenant/namespace, as in acme/billing"),
        ("acme/", "a name has 1 to 64 letters"),
    ] {
        let line = ["parosctl", "namespace", "create", name];
        let error = Cli::try_parse_from(line).expect_err("a bad name");
        assert!(error.to_string().contains(says), "{name}: {error}");
    }
}

#[test]
fn a_person_types_a_command() {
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
        (
            "cell init",
            Command::Cell(CellCommand::Init(CellReach::default())),
        ),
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
            Command::Journal(JournalCommand::List {
                of: JournalsOf::Tenant(acme()),
            }),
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
        (
            "universe status",
            Command::Universe(UniverseCommand::Status),
        ),
        ("cell list", Command::Cell(CellCommand::List)),
        (
            "cell status",
            Command::Cell(CellCommand::Status(CellReach::default())),
        ),
        (
            "cell history",
            Command::Cell(CellCommand::History(CellReach::default())),
        ),
        (
            "node list",
            Command::Node(NodeCommand::List(CellReach::default())),
        ),
        (
            "node status 10.0.1.2:4500",
            Command::Node(NodeCommand::Status {
                node: socket(2),
                cell: CellReach::default(),
            }),
        ),
        (
            "tenant status acme",
            Command::Tenant(TenantCommand::Status { tenant: acme() }),
        ),
        (
            "journal status acme/default/orders",
            Command::Journal(JournalCommand::Status { journal: journal() }),
        ),
    ] {
        means(line, command);
    }
}

#[test]
fn an_option_can_come_after_the_command() {
    for line in [
        "parosctl --universe 10.0.1.1:4500 --timeout 7 journal list acme",
        "parosctl --universe 10.0.1.1:4500 journal list acme --timeout 7",
        "parosctl --universe 10.0.1.1:4500 tenant list --timeout 7",
    ] {
        let limit = parse(line).map(|cli| cli.timeout);
        assert_eq!(limit, Ok(Duration::from_secs(7)), "{line}");
    }
    let after = parse("parosctl tenant list --universe 10.0.1.1:4500");
    assert_eq!(after.map(|cli| cli.reach.machines), Ok(vec![socket(1)]));
    for line in ["parosctl --json tenant list", "parosctl tenant list --json"] {
        assert_eq!(parse(line).map(|cli| cli.json), Ok(true), "{line}");
    }
}

#[test]
fn a_person_gives_a_time_limit() {
    let limit = |text: &str| {
        let line = format!("parosctl --timeout {text} cell init --cell 10.0.1.1:4500");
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
        (
            "--universe machine-1 tenant list",
            ErrorKind::ValueValidation,
        ),
        (
            "--universe 10.0.1.1:4500 journal create",
            ErrorKind::MissingRequiredArgument,
        ),
        (
            "--universe 10.0.1.1:4500 journal create orders",
            ErrorKind::ValueValidation,
        ),
        (
            "--universe 10.0.1.1:4500 journal create acme/orders",
            ErrorKind::ValueValidation,
        ),
        (
            "--universe 10.0.1.1:4500 journal create a/b/c/d",
            ErrorKind::ValueValidation,
        ),
        (
            "--universe 10.0.1.1:4500 journal read acme/default/orders --limit 0",
            ErrorKind::ValueValidation,
        ),
        ("cell", ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand),
        // The commands with no thing, or with the thing after the action.
        ("init", ErrorKind::InvalidSubcommand),
        ("status", ErrorKind::InvalidSubcommand),
        ("status cell", ErrorKind::InvalidSubcommand),
        ("list cell", ErrorKind::InvalidSubcommand),
        ("cell details", ErrorKind::InvalidSubcommand),
        // A name can be in any cell of the universe.
        (
            "tenant list --cell 10.0.1.1:4500",
            ErrorKind::UnknownArgument,
        ),
        ("--cell 10.0.1.1:4500 cell init", ErrorKind::UnknownArgument),
        ("completion", ErrorKind::MissingRequiredArgument),
        ("--version", ErrorKind::DisplayVersion),
        ("help journal write", ErrorKind::DisplayHelp),
        (
            "--universe 10.0.1.1:4500 journal read acme/default/orders --from -1",
            ErrorKind::UnknownArgument,
        ),
        (
            "--universe 10.0.1.1:4500 tenant create a/b",
            ErrorKind::ValueValidation,
        ),
        (
            "--universe 10.0.1.1:4500 delete a",
            ErrorKind::InvalidSubcommand,
        ),
    ] {
        assert_eq!(parse(&format!("parosctl {line}")), Err(kind), "{line}");
    }
}

#[test]
fn a_command_asks_the_nodes_of_its_option() {
    let nodes = |line: &str| {
        let cli = parse(line).expect("a right line");
        cli.nodes().map(<[SocketAddr]>::to_vec)
    };
    let (one, two) = ("10.0.1.1:4500", "10.0.1.2:4500");
    for command in [
        "cell status",
        "cell history",
        "node list",
        "node status 10.0.1.2:4500",
    ] {
        // The cell that a person names, else any node of the universe.
        let line = format!("parosctl --universe {one} {command}");
        assert_eq!(nodes(&line), Ok(vec![socket(1)]), "{line}");
        let line = format!("{line} --cell {two}");
        assert_eq!(nodes(&line), Ok(vec![socket(2)]), "{line}");
        assert_eq!(nodes(&format!("parosctl {command}")), Err(NoNodes::Cell));
    }
    // A new cell is made of the nodes that a person names for it, and of no other ones.
    let line = format!("parosctl --universe {one} cell init");
    assert_eq!(nodes(&line), Err(NoNodes::NewCell));
    assert_eq!(nodes(&format!("{line} --cell {two}")), Ok(vec![socket(2)]));
    let names = [
        "tenant list",
        "journal list acme",
        "universe status",
        "cell list",
    ];
    for command in names {
        assert_eq!(
            nodes(&format!("parosctl {command}")),
            Err(NoNodes::Universe)
        );
    }
}

#[test]
fn a_command_with_no_node_says_how_to_name_one() {
    for (line, text, code, option) in [
        (
            "tenant list",
            "which universe? No node of it is named",
            "no_universe",
            "--universe ",
        ),
        (
            "cell status",
            "which cell? No node of it is named",
            "no_cell",
            "--cell ",
        ),
        (
            "cell init",
            "which nodes form the cell? None is named",
            "no_cell",
            "--cell ",
        ),
    ] {
        let cli = parse(&format!("parosctl {line}")).expect("a right line");
        let error = Error::NoNodes(cli.nodes().expect_err("no node"));
        assert_eq!(error.to_string(), text);
        assert_eq!(error.json(&cli)["error"]["code"], code);
        let hint = error.hint(&cli).expect("a hint");
        assert!(hint.contains(option), "{hint}");
        let every = hint.contains("export PAROS_UNIVERSE=");
        assert_eq!(every, line != "cell init", "{hint}");
    }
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
fn cell_list_prints_one_line_for_each_cell() {
    let map = Map::of_one(UniverseId(0xab), CellId(0xce), [socket(2), socket(1)]);
    let expected = "\
CELL              ADDRESSES
00000000000000ce  10.0.1.1:4500, 10.0.1.2:4500
";
    let answer = cells(&map);
    assert_eq!(answer.text, expected);
    let json = json!({
        "universe": "00000000000000ab",
        "cells": [{"cell": "00000000000000ce", "addresses": ["10.0.1.1:4500", "10.0.1.2:4500"]}],
    });
    assert_eq!(answer.json, json);
}

#[test]
fn node_list_prints_the_nodes_in_the_order_of_the_addresses() {
    let node = |machine, n, in_service| MachineOf {
        machine,
        socket: socket(n).to_string(),
        in_service,
    };
    // The node that lost its disk is out of service, and a new one took its address.
    let reply = MachinesReply {
        status: 0,
        machines: vec![node(1, 2, false), node(2, 1, true), node(3, 2, true)],
    };
    let answer = listed_nodes(&reply).expect("addresses");
    let expected = "\
NODE           IN SERVICE
10.0.1.1:4500  yes
10.0.1.2:4500  yes
10.0.1.2:4500  no
";
    assert_eq!(answer.text, expected);
    let one = |n: u8, in_service| json!({"node": socket(n).to_string(), "in_service": in_service});
    let all = json!({"nodes": [one(1, true), one(2, true), one(2, false)]});
    assert_eq!(answer.json, all);
    let wrong = MachinesReply {
        status: 0,
        machines: vec![MachineOf {
            socket: "machine-1".to_owned(),
            ..node(1, 1, true)
        }],
    };
    assert!(listed_nodes(&wrong).is_err());
}

#[test]
fn an_action_first_gets_the_order_and_an_action_after_its_thing_does_not() {
    let tip = |line: &str| {
        let error = Cli::try_parse_from(line.split(' ')).expect_err("a wrong line");
        misplaced(&error)
    };
    for line in [
        "parosctl status cell",
        "parosctl list cells",
        "parosctl status",
    ] {
        let said = tip(line).unwrap_or_default();
        assert!(said.contains("parosctl cell status"), "{line}: {said}");
    }
    for line in [
        "parosctl cell create x",
        "parosctl universe list",
        "parosctl node init",
        "parosctl delete a",
    ] {
        assert_eq!(tip(line), None, "{line}");
    }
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

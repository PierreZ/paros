//! The command line of `parosd`, and what it refuses.

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::net::SocketAddr;
use std::net::TcpListener;
use std::os::unix::ffi::OsStringExt;
use std::path::PathBuf;
use std::process::Command;

use clap::error::ErrorKind;
use clap::{CommandFactory, Parser};
use paros_client::CellId;
use paros_client::variables::VARIABLES;
use parosd::flags::{BadFlags, Flags};

fn parse(line: &str) -> Result<Flags, ErrorKind> {
    Flags::try_parse_from(line.split(' ')).map_err(|error| error.kind())
}

fn socket(text: &str) -> SocketAddr {
    text.parse().expect("an address")
}

#[test]
fn the_definition_is_sound() {
    Flags::command().debug_assert();
}

#[test]
fn the_flags_name_a_machine() {
    let cell = "127.0.0.1:4501,127.0.0.1:4502,127.0.0.1:4503";
    let line = format!("parosd --listen 127.0.0.1:4502 --data ./cell/2 --cell {cell}");
    let settings = parse(&line).expect("flags").settings().expect("a machine");
    assert_eq!(settings.socket, socket("127.0.0.1:4502"));
    // The machine does not ask itself. The IP is the same for all.
    assert_eq!(
        settings.others,
        ["127.0.0.1:4501", "127.0.0.1:4503"].map(socket)
    );
    let here = std::env::current_dir().expect("a directory");
    assert_eq!(PathBuf::from(settings.dir), here.join("cell/2"));
}

#[test]
fn a_machine_is_for_one_cell_or_for_any() {
    let line = "parosd --listen 127.0.0.1:1 --data d";
    let cell = |line: &str| parse(line).map(|flags| flags.settings().expect("a machine").cell);
    assert_eq!(cell(line), Ok(None));
    let id = |text: &str| cell(&format!("{line} --cell-id {text}"));
    assert_eq!(id("00000000000000ce"), Ok(Some(CellId(0xCE))));
    for wrong in ["0000000000000000", "ce", "cell-1"] {
        assert_eq!(id(wrong), Err(ErrorKind::ValueValidation), "{wrong}");
    }
}

#[test]
fn the_log_has_a_level() {
    let level = |level: &str| {
        let line = format!("parosd --listen 127.0.0.1:1 --data d --log {level}");
        parse(&line).map(|flags| flags.log.to_string())
    };
    assert_eq!(level("debug"), Ok("debug".to_owned()));
    assert_eq!(level("loud"), Err(ErrorKind::ValueValidation));
}

#[test]
fn an_address_that_nobody_can_call_is_refused() {
    for listen in ["127.0.0.1:0", "0.0.0.0:4501", "[::]:4501"] {
        let flags = parse(&format!("parosd --listen {listen} --data d")).expect("flags");
        let refused = flags.settings().map(|settings| settings.socket);
        assert_eq!(refused, Err(BadFlags::Listen(socket(listen))), "{listen}");
    }
}

#[test]
fn the_metrics_have_a_port_of_their_own() {
    let metrics = |at: &str| {
        let line = format!("parosd --listen 127.0.0.1:4501 --data d --metrics {at}");
        let flags = parse(&line).expect("flags");
        flags.settings().map(|_| flags.metrics)
    };
    // To answer on every address of the host is fine here.
    for at in ["127.0.0.1:5501", "0.0.0.0:5501"] {
        assert_eq!(metrics(at), Ok(Some(socket(at))));
    }
    for at in ["127.0.0.1:0", "127.0.0.1:4501", "0.0.0.0:4501"] {
        assert_eq!(metrics(at), Err(BadFlags::Metrics(socket(at))), "{at}");
    }
    let none = parse("parosd --listen 127.0.0.1:4501 --data d").expect("flags");
    assert_eq!(none.metrics, None);
}

#[test]
fn a_directory_that_is_not_text_is_refused() {
    let data = OsString::from_vec(b"cell/\xff".to_vec());
    let line = ["parosd", "--listen", "127.0.0.1:4501", "--data"].map(OsString::from);
    let flags = Flags::try_parse_from(line.into_iter().chain([data.clone()])).expect("flags");
    let refused = flags.settings().map(|settings| settings.dir);
    assert_eq!(refused, Err(BadFlags::Data(data.into())));
}

#[test]
fn a_bad_line_is_refused() {
    for (line, kind) in [
        ("--data d", ErrorKind::MissingRequiredArgument),
        ("--listen 127.0.0.1:1", ErrorKind::MissingRequiredArgument),
        (
            "--listen machine-1:4501 --data d",
            ErrorKind::ValueValidation,
        ),
        (
            "--listen 127.0.0.1:1 --data d --cell machine-2",
            ErrorKind::ValueValidation,
        ),
    ] {
        assert_eq!(parse(&format!("parosd {line}")), Err(kind), "{line}");
    }
}

/// The variables that the command line of `program` reads.
fn read_by(program: &clap::Command) -> Vec<String> {
    let variables = program.get_arguments().filter_map(clap::Arg::get_env);
    let variables = variables.map(|name| name.to_string_lossy().into_owned());
    let commands = program.get_subcommands().flat_map(read_by);
    variables.chain(commands).collect()
}

#[test]
fn the_list_of_the_variables_is_the_one_that_the_programs_read() {
    let programs = [Flags::command(), parosctl::Cli::command()];
    let read: BTreeSet<_> = programs.iter().flat_map(read_by).collect();
    assert_eq!(read, VARIABLES.map(str::to_owned).into());
}

/// What `parosd` prints on stderr with `flags` and one more variable, and its
/// exit code.
fn start(flags: &[&str], name: &str, value: &str) -> (Option<i32>, String) {
    let mut parosd = Command::new(env!("CARGO_BIN_EXE_parosd"));
    for known in VARIABLES {
        parosd.env_remove(known);
    }
    let ended = parosd.args(flags).env(name, value).output();
    let ended = ended.expect("parosd starts");
    (
        ended.status.code(),
        String::from_utf8_lossy(&ended.stderr).into_owned(),
    )
}

#[test]
fn a_variable_that_no_program_reads_is_refused() {
    // The port 0 ends the program before it makes a file.
    let flags = ["--listen", "127.0.0.1:0", "--data", "d"];
    for name in ["PAROS_CEL", "PAROSD_LOGS", "PAROSCTL_CELL"] {
        for flags in [&flags[..], &[]] {
            let (code, printed) = start(flags, name, "x");
            assert_eq!(code, Some(70), "{printed}");
            let error = format!("ERROR: unknown variable {name}. ");
            assert!(printed.starts_with(&error), "{printed}");
        }
    }
    assert_eq!(
        start(&["--help"], "PAROS_CEL", "x"),
        (Some(0), String::new())
    );
}

#[test]
fn a_known_variable_with_a_wrong_value_gets_the_error_of_the_value() {
    let flags = ["--listen", "127.0.0.1:0", "--data", "d"];
    for (name, value, error) in [
        ("PAROS_CELL", "machine-2", "invalid value 'machine-2'"),
        ("PAROSD_LOG", "loud", "invalid value 'loud'"),
        ("PAROS_CELL_ID", "ce", "invalid value 'ce'"),
        // The next ones are right: the address is what parosd refuses.
        ("PAROSD_LOG", "info", "is not an address"),
        ("PAROS_CELL", "127.0.0.1:4502", "is not an address"),
        ("PAROS_CELL_ID", "00000000000000ce", "is not an address"),
        ("PAROS_TIMEOUT", "3", "is not an address"),
        ("PAROSITE", "3", "is not an address"),
    ] {
        let (code, printed) = start(&flags, name, value);
        assert_eq!(code, Some(70), "{printed}");
        assert!(printed.contains(error), "{name}: {printed}");
    }
}

#[test]
fn an_address_that_another_process_has_is_named() {
    let taken = TcpListener::bind("127.0.0.1:0").expect("a free port");
    let listen = taken.local_addr().expect("an address").to_string();
    let dir = std::env::temp_dir().join(format!("parosd-taken-{}", std::process::id()));
    let data = dir.to_str().expect("a path of UTF-8");
    let (code, printed) = start(&["--listen", &listen, "--data", data], "PAROSD_LOG", "info");
    std::fs::remove_dir_all(&dir).expect("parosd made its directory");
    // A start after the other process ended works.
    assert_eq!(code, Some(75), "{printed}");
    let error = format!("another process listens on {listen}\n");
    assert!(printed.ends_with(&error), "{printed}");
}

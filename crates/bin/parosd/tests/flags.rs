//! The command line of `parosd`, and what it refuses.

use std::ffi::OsString;
use std::net::SocketAddr;
use std::os::unix::ffi::OsStringExt;
use std::path::PathBuf;

use clap::error::ErrorKind;
use clap::{CommandFactory, Parser};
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

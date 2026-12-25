//! The program `parosctl` refuses a variable that no program of paros reads,
//! and an empty list of machines.

use std::process::Command;

/// What `parosctl` prints on stderr with `arguments` and the variable `name`,
/// and its exit code.
fn start(arguments: &[&str], name: &str, value: &str) -> (Option<i32>, String) {
    let mut parosctl = Command::new(env!("CARGO_BIN_EXE_parosctl"));
    let ended = parosctl.args(arguments).env(name, value).output();
    let ended = ended.expect("parosctl starts");
    let printed = String::from_utf8_lossy(&ended.stderr).into_owned();
    (ended.status.code(), printed)
}

#[test]
fn an_unknown_variable_is_refused_before_a_wrong_line() {
    let right = ["--cell", "127.0.0.1:1", "tenant", "list"];
    for arguments in [&right[..], &["--wrong"], &["tenant", "list"]] {
        let (code, printed) = start(arguments, "PAROS_CEL", "x");
        assert_eq!(code, Some(2), "{printed}");
        let error = "ERROR: unknown variable PAROS_CEL. ";
        assert!(printed.starts_with(error), "{printed}");
    }
    assert_eq!(
        start(&["--help"], "PAROS_CEL", "x"),
        (Some(0), String::new())
    );
}

#[test]
fn an_empty_list_of_machines_is_refused() {
    let (code, printed) = start(&["status"], "PAROS_CELL", "");
    assert_eq!(code, Some(2), "{printed}");
    assert!(printed.contains("no address is there"), "{printed}");
}

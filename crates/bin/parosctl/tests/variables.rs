//! The program `parosctl` refuses a variable that no program of paros reads.

use std::process::Command;

/// What `parosctl` prints on stderr with `arguments` and `PAROS_CEL`, and its
/// exit code.
fn start(arguments: &[&str]) -> (Option<i32>, String) {
    let mut parosctl = Command::new(env!("CARGO_BIN_EXE_parosctl"));
    let ended = parosctl.args(arguments).env("PAROS_CEL", "x").output();
    let ended = ended.expect("parosctl starts");
    let printed = String::from_utf8_lossy(&ended.stderr).into_owned();
    (ended.status.code(), printed)
}

#[test]
fn an_unknown_variable_is_refused_before_a_wrong_line() {
    let right = ["--cell", "127.0.0.1:1", "tenant", "list"];
    for arguments in [&right[..], &["--wrong"], &["tenant", "list"]] {
        let (code, printed) = start(arguments);
        assert_eq!(code, Some(2), "{printed}");
        let error = "ERROR: unknown variable PAROS_CEL. ";
        assert!(printed.starts_with(error), "{printed}");
    }
    assert_eq!(start(&["--help"]), (Some(0), String::new()));
}

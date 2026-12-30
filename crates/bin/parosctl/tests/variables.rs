//! The program `parosctl` refuses a variable that no program of paros reads,
//! and an empty list of nodes. Its exit code says what `status` prints.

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
    let right = ["--universe", "127.0.0.1:1", "tenant", "list"];
    for arguments in [&right[..], &["--wrong"], &["tenant", "list"]] {
        let (code, printed) = start(arguments, "PAROS_CEL", "x");
        assert_eq!(code, Some(2), "{printed}");
        let error = "Error: unknown variable PAROS_CEL. ";
        assert!(printed.starts_with(error), "{printed}");
    }
    assert_eq!(
        start(&["--help"], "PAROS_CEL", "x"),
        (Some(0), String::new())
    );
}

#[test]
fn an_empty_list_of_nodes_is_refused() {
    for variable in ["PAROS_CELL", "PAROS_UNIVERSE"] {
        let (code, printed) = start(&["cell", "status"], variable, "");
        assert_eq!(code, Some(2), "{printed}");
        assert!(printed.contains("no address is there"), "{printed}");
    }
}

#[test]
fn a_status_with_no_answer_ends_with_code_1_and_no_error() {
    let arguments = ["cell", "status", "--cell", "127.0.0.1:1"];
    let mut parosctl = Command::new(env!("CARGO_BIN_EXE_parosctl"));
    let ended = parosctl
        .args(arguments)
        .env_remove("PAROS_TIMEOUT")
        .output();
    let ended = ended.expect("parosctl starts");
    let text = "The cell is unavailable: no node answered.\n\nNodes that were asked:\n  127.0.0.1:1            (no answer)\n";
    assert_eq!(String::from_utf8_lossy(&ended.stdout), text);
    assert_eq!(String::from_utf8_lossy(&ended.stderr), "");
    assert_eq!(ended.status.code(), Some(1));
}

/// What `parosctl` prints on stdout and stderr with no variable, and its exit
/// code.
fn alone(arguments: &[&str]) -> (String, String, Option<i32>) {
    let mut parosctl = Command::new(env!("CARGO_BIN_EXE_parosctl"));
    let ended = parosctl
        .args(arguments)
        .env_remove("PAROS_CELL")
        .env_remove("PAROS_UNIVERSE")
        .env_remove("PAROS_TIMEOUT")
        .output();
    let ended = ended.expect("parosctl starts");
    let [out, err] =
        [&ended.stdout, &ended.stderr].map(|text| String::from_utf8_lossy(text).into_owned());
    (out, err, ended.status.code())
}

#[test]
fn a_command_with_no_node_ends_with_code_2_and_a_hint() {
    let (out, err, code) = alone(&["tenant", "list"]);
    assert_eq!((out.as_str(), code), ("", Some(2)));
    assert!(err.starts_with("Error: which universe? "), "{err}");
    assert!(err.contains("export PAROS_UNIVERSE="), "{err}");
    // The completion needs none.
    let (out, err, code) = alone(&["completion", "bash"]);
    assert_eq!((err.as_str(), code), ("", Some(0)));
    assert!(out.contains("parosctl"), "{out}");
}

#[test]
fn a_cell_at_a_wrong_place_gets_a_hint() {
    for line in [
        &["tenant", "list", "--cell", "127.0.0.1:1"][..],
        &["--cell", "127.0.0.1:1", "cell", "init"],
        &["journal", "status", "a/b/c", "--cell-id=00000000000000ce"],
    ] {
        let (out, err, code) = alone(line);
        assert_eq!((out.as_str(), code), ("", Some(2)));
        assert!(
            err.starts_with("error: unexpected argument '--cell"),
            "{err}"
        );
        assert!(
            err.contains("name any node with --universe") && !err.contains("tip:"),
            "{err}"
        );
        let (_, err, _) = alone(&[line, &["--json"]].concat());
        let error: serde_json::Value = err.parse().expect("JSON");
        assert!(
            error["error"]["hint"].to_string().contains("--universe"),
            "{err}"
        );
    }
    // Another wrong option gets the text of clap.
    let (_, err, _) = alone(&["tenant", "list", "--cel", "127.0.0.1:1"]);
    assert!(err.contains("Usage:"), "{err}");
}

#[test]
fn an_error_with_json_is_json_and_nothing_else() {
    for (arguments, code, names) in [
        (
            &["--json", "tenant", "list"][..],
            "no_universe",
            "which universe?",
        ),
        (&["--json", "tenant", "lost"], "usage", "'list'"),
        (
            &["journal", "read", "acme/orders", "--json"],
            "usage",
            "acme/default/orders",
        ),
        (
            &["--json", "journal", "create"],
            "usage",
            "<TENANT/NAMESPACE/JOURNAL>",
        ),
        (&["--json", "cell"], "usage", "status"),
        (
            &["--json", "status", "cell"],
            "usage",
            "parosctl cell status",
        ),
    ] {
        let (out, err, _) = alone(arguments);
        assert_eq!(out, "");
        let error: serde_json::Value = err.parse().expect("JSON");
        assert_eq!(error["error"]["code"], code, "{err}");
        // It names what is wrong, or what to choose from.
        let words = ["message", "hint"].map(|name| error["error"][name].to_string());
        assert!(words.concat().contains(names), "{err}");
        assert!(!err.contains("For more information"), "{err}");
    }
}

/// A reader of stderr that left, as in `parosctl ... 2>&1 | true`, changes no exit
/// code.
#[test]
fn a_reader_of_stderr_that_left_changes_no_exit_code() {
    for arguments in [
        &["tenant", "list"][..],
        &["tenant", "list", "--json"],
        &["--wrong"],
        &["--wrong", "--json"],
    ] {
        let (reader, writer) = std::io::pipe().expect("a pipe");
        drop(reader);
        let mut parosctl = Command::new(env!("CARGO_BIN_EXE_parosctl"));
        let parosctl = parosctl
            .args(arguments)
            .env_remove("PAROS_CELL")
            .env_remove("PAROS_UNIVERSE");
        let ended = parosctl.stderr(writer).status().expect("parosctl starts");
        assert_eq!(ended.code(), Some(2), "{arguments:?}");
    }
}

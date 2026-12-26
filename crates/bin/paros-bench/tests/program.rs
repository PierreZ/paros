//! The program `paros-bench`: its exit codes, which a script reads.

use std::path::PathBuf;
use std::process::{Command, Output};
use std::time::Duration;

use paros_bench::report::{Check, Numbers, Report, Shape, Source};

/// 10 records of 5 ms in one second, on the journal `bench/SEED`.
fn report(seed: u64) -> Report {
    let mut write = Numbers::default();
    write.answer_in_time(10);
    for _ in 0..10 {
        write.record(Duration::from_millis(5));
    }
    Report {
        runs: vec![Source {
            seed,
            journals: vec![format!("bench/{seed}")],
            nodes: Vec::new(),
            commit: None,
            host: None,
        }],
        shape: Shape {
            load: "append-only".to_owned(),
            writers: 1,
            record_bytes: 100,
            rate: 10,
            warmup_ms: 0,
            duration_ms: 1000,
        },
        write,
        stopped: Vec::new(),
        check: Check {
            records: 10,
            wrong: Vec::new(),
        },
    }
}

/// The file of `report`, with a name that no other test uses.
fn file(name: &str, report: &Report) -> PathBuf {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
    let json = report.json().expect("the keys are text");
    std::fs::write(&path, json.to_string()).expect("the file is written");
    path
}

fn bench(words: &[&str]) -> (Option<i32>, String, String) {
    let mut program = Command::new(env!("CARGO_BIN_EXE_paros-bench"));
    for name in ["PAROS_CELL", "PAROS_CELL_ID"] {
        program.env_remove(name);
    }
    let Output {
        status,
        stdout,
        stderr,
    } = program.args(words).output().expect("the program starts");
    let text = |bytes| String::from_utf8(bytes).expect("it prints text");
    (status.code(), text(stdout), text(stderr))
}

#[test]
fn a_limit_that_breaks_ends_with_code_1() {
    let file = file("one.json", &report(1));
    let file = file.to_str().expect("a name in letters");
    let ended = |limit| bench(&["report", file, "--expect", "errors == 0", "--expect", limit]);
    let (code, printed, _) = ended("write.p99 < 6ms");
    assert_eq!(code, Some(0), "{printed}");
    assert!(printed.contains("write.p99 < 6ms: holds"), "{printed}");
    let (code, printed, _) = ended("write.p99 < 4ms");
    assert_eq!(code, Some(1), "{printed}");
    assert!(printed.contains("write.p99 < 4ms: FAILS"), "{printed}");
    let (code, _, error) = ended("write.p98 < 4ms");
    assert_eq!(code, Some(2), "{error}");
}

#[test]
fn a_wrong_record_ends_with_code_1() {
    let mut wrong = report(1);
    wrong.check.wrong.push("record 3 is missing".to_owned());
    let file = file("wrong.json", &wrong);
    let (code, printed, _) = bench(&["report", file.to_str().expect("a name in letters")]);
    assert_eq!(code, Some(1), "{printed}");
}

#[test]
fn the_reports_of_two_programs_add() {
    let (one, two) = (file("a.json", &report(1)), file("b.json", &report(2)));
    let mut other = report(3);
    other.shape.rate = 11;
    let other = file("c.json", &other);
    let name = |file: &PathBuf| file.to_str().expect("a name in letters").to_owned();
    let rate = ["--expect", "write.rate == 20"];
    let words = ["report", &name(&one), &name(&two), rate[0], rate[1]];
    let (code, printed, error) = bench(&words);
    assert_eq!(code, Some(0), "{printed}{error}");
    let (code, _, error) = bench(&["report", &name(&one), &name(&other)]);
    assert_eq!(code, Some(1));
    assert!(error.contains("the runs are not equal"), "{error}");
}

#[test]
fn a_run_with_no_cell_says_what_to_name() {
    let (code, _, error) = bench(&["run"]);
    assert_eq!(code, Some(2));
    assert!(error.contains("--cell or PAROS_CELL"), "{error}");
}

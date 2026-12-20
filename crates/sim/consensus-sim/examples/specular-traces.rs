//! Write the traces of every harness of `consensus_sim::specular` as the
//! NDJSON files of a Specular trace harness (`docs/specular.md`).
//!
//! `cargo run --release -p consensus-sim --example specular-traces -- <folder>`
//! writes `<folder>/<harness>-<seed>.ndjson` for each kept walk and
//! `<folder>/controls/<control>-<seed>.ndjson` for each walk that holds a
//! planted bug and passes the oracles, and fails when a harness leaves a
//! rule unmet. `scripts/specular.sh` runs it.

use std::path::PathBuf;
use std::process::ExitCode;

use consensus_sim::specular::{Control, Harness, Recorded};

fn main() -> ExitCode {
    let Some(folder) = std::env::args_os().nth(1).map(PathBuf::from) else {
        eprintln!("usage: specular-traces <folder>");
        return ExitCode::FAILURE;
    };
    if let Err(err) = std::fs::create_dir_all(&folder) {
        eprintln!("cannot create {}: {err}", folder.display());
        return ExitCode::FAILURE;
    }
    let controls = folder.join("controls");
    if let Err(err) = std::fs::create_dir_all(&controls) {
        eprintln!("cannot create {}: {err}", controls.display());
        return ExitCode::FAILURE;
    }
    let mut ok = true;
    for harness in Harness::all() {
        let name = harness.name();
        let search = harness.traces();
        ok &= write(&folder, &name, &search.recorded);
        println!("{name}: {} traces", search.recorded.len());
        if !search.unmet.is_empty() {
            eprintln!("{name}: no walk meets {:?}", search.unmet);
            ok = false;
        }
    }
    // A walk of a control that an oracle fails panics inside the walk, which
    // keeps the failure and moves on: the panic message is noise here.
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    for control in Control::all() {
        let name = control.name();
        let recorded = control.traces();
        ok &= write(&controls, &name, &recorded);
        println!("control {name}: {} traces", recorded.len());
        if recorded.is_empty() {
            eprintln!("control {name}: the oracles caught every walk");
            ok = false;
        }
    }
    std::panic::set_hook(hook);
    if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Write each trace of `recorded` as `<folder>/<name>-<seed>.ndjson`.
fn write(folder: &std::path::Path, name: &str, recorded: &[Recorded]) -> bool {
    let mut ok = true;
    for one in recorded {
        let file = folder.join(format!("{name}-{}.ndjson", one.seed));
        let written = one
            .trace
            .to_specular_ndjson()
            .map_err(|err| err.to_string())
            .and_then(|text| std::fs::write(&file, text).map_err(|err| err.to_string()));
        if let Err(err) = written {
            eprintln!("{}: {err}", file.display());
            ok = false;
        }
    }
    ok
}

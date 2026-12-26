//! Gives the program the commit of its work tree, which its reports name, with
//! `-dirty` behind it when a file is not committed. A build outside a work tree has
//! none.

use std::process::Command;

fn git(words: &[&str]) -> Option<String> {
    let ended = Command::new("git").args(words).output();
    let ended = ended.ok().filter(|ended| ended.status.success())?;
    Some(String::from_utf8(ended.stdout).ok()?.trim().to_owned())
}

fn main() {
    for built_from in ["crates", "Cargo.toml", "Cargo.lock"] {
        println!("cargo:rerun-if-changed=../../../{built_from}");
    }
    // The log of HEAD grows with each commit and each checkout.
    if let Some(log) = git(&["rev-parse", "--git-path", "logs/HEAD"]) {
        println!("cargo:rerun-if-changed={log}");
    }
    if let Some(commit) = git(&[
        "describe",
        "--always",
        "--dirty",
        "--abbrev=40",
        "--exclude=*",
    ]) {
        println!("cargo:rustc-env=BUILD_COMMIT={commit}");
    }
}

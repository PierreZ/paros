//! The program `parosd`: one machine of a cell, on real sockets and a real
//! disk. The work is in the library ([`parosd::run`]).
//!
//! The process never runs a second machine after the first one ended: a late
//! write of the first can still land. Whoever starts the program starts it
//! again.

use std::fmt;
use std::fs::{File, TryLockError};
use std::io::Write as _;
use std::path::Path;
use std::pin::pin;
use std::process::ExitCode;

use clap::Parser;
use futures::future::{Either, select};
use moonpool_core::TokioProviders;
use paros_control::cell::MachineId;
use parosd::flags::Flags;
use parosd::{Found, MachineError, Reports, Settings};
use tokio::signal::unix::{SignalKind, signal};

/// The disk or the network failed: start the program again (`EX_TEMPFAIL`).
const AGAIN: u8 = 75;

/// A wrong flag or a bug: the same start fails again (`EX_SOFTWARE`).
const BROKEN: u8 = 70;

fn main() -> ExitCode {
    let flags = match Flags::try_parse() {
        Ok(flags) => flags,
        Err(error) => {
            // `--help` is an error of clap too, and it goes to stdout.
            let _ = error.print();
            return if error.use_stderr() {
                ExitCode::from(BROKEN)
            } else {
                ExitCode::SUCCESS
            };
        }
    };
    match machine(&flags) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            say(format_args!("ERROR: {error}"));
            ExitCode::from(match error {
                MachineError::Failed(_) => AGAIN,
                MachineError::Broken(_) => BROKEN,
            })
        }
    }
}

/// Prints `line` on stderr. A log that takes no more text, on a full disk
/// for example, does not change how the program ends.
fn say(line: fmt::Arguments<'_>) {
    let _ = writeln!(std::io::stderr(), "{line}");
}

/// Says which machine starts, before it deletes a store.
fn found(machine: MachineId, found: Found) {
    let id = machine.0;
    match found {
        Found::Manifest => say(format_args!("machine {id:x} starts again")),
        Found::New {
            damaged: true,
            stores,
        } => say(format_args!(
            "WARNING: the manifest is damaged. This is now the new machine {id:x}. \
             Stores of the old one that it deletes: {stores}"
        )),
        Found::New { stores: 0, .. } => say(format_args!("new machine {id:x}")),
        Found::New { stores, .. } => say(format_args!(
            "WARNING: no manifest. This is the new machine {id:x}. \
             Stores of an old one that it deletes: {stores}"
        )),
    }
}

fn broken(what: impl fmt::Display) -> MachineError {
    MachineError::Broken(what.to_string())
}

/// Runs the machine until it fails, or until a signal stops the process.
fn machine(flags: &Flags) -> Result<(), MachineError> {
    let settings = flags.settings().map_err(broken)?;
    // The system frees the lock when the process is gone, and never before:
    // a disk call of this process can still run when this function returns.
    std::mem::forget(lock(&settings.dir)?);
    say(format_args!(
        "parosd {} in {}",
        settings.socket, settings.dir
    ));
    // Each store of the machine holds about four open files, and the usual
    // soft limit of macOS is 256. A machine that cannot raise it still starts.
    if let Err(error) = rlimit::increase_nofile_limit(u64::MAX) {
        say(format_args!(
            "WARNING: cannot raise the limit of open files: {error}"
        ));
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(MachineError::Failed)?;
    let ended = runtime.block_on(until_a_signal(&settings));
    // A call that the disk never ends must not hold the process.
    runtime.shutdown_background();
    ended
}

/// The stores are safe against a crash, so a signal ends the machine at
/// once.
async fn until_a_signal(settings: &Settings) -> Result<(), MachineError> {
    let mut stop = signal(SignalKind::terminate()).map_err(MachineError::Failed)?;
    let mut interrupt = signal(SignalKind::interrupt()).map_err(MachineError::Failed)?;
    let signals = async {
        select(pin!(stop.recv()), pin!(interrupt.recv())).await;
    };
    let watch = Reports(found);
    let run = parosd::run(TokioProviders::new(), settings, &watch);
    match select(pin!(run), pin!(signals)).await {
        Either::Left((error, _)) => Err(error),
        Either::Right(_) => Ok(()),
    }
}

/// Takes the directory for this process, and makes it when it is not there.
/// The lock lasts as long as the file.
fn lock(dir: &str) -> Result<File, MachineError> {
    let at = Path::new(dir).join("LOCK");
    let made = std::fs::create_dir_all(dir).and_then(|()| File::create(&at));
    let file = made.map_err(|error| broken(format!("cannot use {dir}: {error}")))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(broken(format!("another parosd uses {dir}"))),
        Err(TryLockError::Error(error)) => Err(broken(format!("cannot lock {dir}: {error}"))),
    }
}

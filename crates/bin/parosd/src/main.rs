//! The program `parosd`: one machine of a cell, on real sockets and a real
//! disk. The work is in the library ([`parosd::run`]).
//!
//! The process never runs a second machine after the first one ended: a late
//! write of the first can still land. Whoever starts the program starts it
//! again.

use std::fmt;
use std::fs::{File, TryLockError};
use std::io::{ErrorKind, IsTerminal as _};
use std::path::Path;
use std::pin::pin;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use clap::Parser;
use compio::driver::DriverType;
use compio::runtime::Runtime;
use compio::signal::unix::signal;
use futures::future::{Either, select};
use moonpool_core::CompioProviders;
use paros_client::variables;
use paros_control::cell::MachineId;
use parosd::flags::Flags;
use parosd::{Found, MachineError, Reports, Settings};
use tracing::level_filters::LevelFilter;
use tracing::{error, info, warn};

/// The disk or the network failed: start the program again (`EX_TEMPFAIL`).
const AGAIN: u8 = 75;

/// A wrong flag, a wrong variable or a bug: the same start fails again (`EX_SOFTWARE`).
const BROKEN: u8 = 70;

fn main() -> ExitCode {
    let flags = Flags::try_parse();
    let helps = matches!(&flags, Err(error) if !error.use_stderr());
    if !helps && let Err(error) = variables::check(std::env::vars_os().map(|(name, _)| name)) {
        eprintln!("ERROR: {error}");
        return ExitCode::from(BROKEN);
    }
    let flags = match flags {
        Ok(flags) => flags,
        Err(error) => {
            // `--help` is an error of clap too, and it goes to stdout.
            let _ = error.print();
            return if helps {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(BROKEN)
            };
        }
    };
    log(flags.log);
    match machine(&flags) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            match &error {
                MachineError::Failed(failed) if failed.kind() == ErrorKind::AddrInUse => {
                    error!("{error}: another process listens on {}", flags.listen);
                }
                _ => error!("{error}"),
            }
            ExitCode::from(match error {
                MachineError::Failed(_) => AGAIN,
                MachineError::Broken(_) => BROKEN,
            })
        }
    }
}

/// Prints each event on stderr from now on, with the time. A log that takes no
/// more text, on a full disk for example, does not change how the program
/// ends.
fn log(level: LevelFilter) {
    tracing_subscriber::fmt()
        .with_max_level(level)
        .with_target(false)
        .with_ansi(std::io::stderr().is_terminal())
        .with_writer(std::io::stderr)
        .log_internal_errors(false)
        .init();
}

/// Says which machine starts, before it deletes a store.
fn found(_: MachineId, found: Found) {
    match found {
        Found::Manifest => info!("the machine starts again from its manifest"),
        Found::New {
            damaged: true,
            stores,
        } => warn!(
            "the manifest is damaged. This is now a new machine. \
             Stores of the old one that it deletes: {stores}"
        ),
        Found::New { stores: 0, .. } => info!("a new machine starts"),
        Found::New { stores, .. } => warn!(
            "no manifest. This is a new machine. \
             Stores of an old one that it deletes: {stores}"
        ),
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
    info!("parosd {} in {}", settings.socket, settings.dir);
    // Each store of the machine holds about four open files, and the usual
    // soft limit of macOS is 256. A machine that cannot raise it still starts.
    if let Err(error) = rlimit::increase_nofile_limit(u64::MAX) {
        warn!("cannot raise the limit of open files: {error}");
    }
    let runtime = runtime()?;
    let ended = runtime.block_on(until_a_signal(&settings));
    // A call that the disk never ends must not hold the process.
    std::mem::forget(runtime);
    ended
}

/// The runtime of the machine, which is on `io_uring` on Linux. compio takes its
/// polling driver with no error when the system refuses `io_uring`, and a machine
/// does not start on it.
fn runtime() -> Result<Runtime, MachineError> {
    let runtime = Runtime::new().map_err(MachineError::Failed)?;
    let driver = runtime.driver_type();
    if cfg!(target_os = "linux") && driver != DriverType::IoUring {
        return Err(broken(
            "the system refuses io_uring, and parosd runs on nothing else on Linux. \
             In a container, the seccomp profile must allow io_uring_setup, io_uring_enter \
             and io_uring_register. On a host, the sysctl kernel.io_uring_disabled must not forbid them",
        ));
    }
    info!("the runtime is compio on {driver:?}");
    Ok(runtime)
}

/// The stores are safe against a crash, so a signal ends the machine at
/// once.
async fn until_a_signal(settings: &Settings) -> Result<(), MachineError> {
    let stop = pin!(signal(libc::SIGTERM));
    let interrupt = pin!(signal(libc::SIGINT));
    let watch = Reports(found);
    let run = parosd::run(CompioProviders::new(), settings, &watch);
    match select(pin!(run), select(stop, interrupt)).await {
        Either::Left((error, _)) => Err(error),
        Either::Right((signal, _)) => signal.factor_first().0.map_err(MachineError::Failed),
    }
}

/// How long a new process waits for the directory. The one before it can hold
/// the lock for a moment after it was killed.
const LOCK_WAIT: Duration = Duration::from_secs(10);

/// Takes the directory for this process, and makes it when it is not there.
/// The lock lasts as long as the file.
fn lock(dir: &str) -> Result<File, MachineError> {
    let at = Path::new(dir).join("LOCK");
    let made = std::fs::create_dir_all(dir).and_then(|()| File::create(&at));
    let file = made.map_err(|error| broken(format!("cannot use {dir}: {error}")))?;
    let began = Instant::now();
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(file),
            Err(TryLockError::WouldBlock) if began.elapsed() < LOCK_WAIT => {
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(TryLockError::WouldBlock) => {
                return Err(broken(format!("another parosd uses {dir}")));
            }
            Err(TryLockError::Error(error)) => {
                return Err(broken(format!("cannot lock {dir}: {error}")));
            }
        }
    }
}

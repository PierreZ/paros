//! The program `parosd`: one machine of a cell, on real sockets and a real
//! disk. The work is in the library ([`parosd::run`]).
//!
//! The process never runs a second machine after the first one ended: a late
//! write of the first can still land. Whoever starts the program starts it
//! again.

use std::convert::Infallible;
use std::fmt;
use std::fs::{File, TryLockError};
use std::future::pending;
use std::io::{self, ErrorKind, IsTerminal as _};
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::pin::pin;
use std::process::ExitCode;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use compio::driver::{DriverType, ProactorBuilder};
use compio::runtime::{Runtime, RuntimeBuilder};
use compio::signal::unix::signal;
use futures::future::{Either, select};
use moonpool_core::{CompioProviders, LocalProviders as _};
use paros_client::variables;
use paros_control::cell::MachineId;
use paros_metrics::MemoryMetrics;
use paros_metrics_prometheus::{Limits, serve};
use parosd::flags::Flags;
use parosd::metrics::STARTED;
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
    // The system frees the lock when the process is gone, and no write of this
    // process lands on the next one. A direct write runs on a thread, and the
    // process stays until that call ends. A buffered write only changes the page
    // cache, which the next process reads too.
    std::mem::forget(lock(&settings.dir)?);
    wait_for_port(flags.listen).map_err(MachineError::Failed)?;
    info!("parosd {} in {}", settings.socket, settings.dir);
    // Each store of the machine holds about four open files, and the usual
    // soft limit of macOS is 256. A machine that cannot raise it still starts.
    if let Err(error) = rlimit::increase_nofile_limit(u64::MAX) {
        warn!("cannot raise the limit of open files: {error}");
    }
    let runtime = runtime()?;
    let ended = runtime.block_on(until_a_signal(&settings, flags.metrics));
    // A call that the disk never ends must not hold the process.
    std::mem::forget(runtime);
    ended
}

/// The runtime of the machine, on `io_uring` only on Linux. compio left alone
/// takes its polling driver with no error when `io_uring` fails.
fn runtime() -> Result<Runtime, MachineError> {
    let mut driver = ProactorBuilder::new();
    if cfg!(target_os = "linux") {
        driver.driver_type(DriverType::IoUring);
    }
    let runtime = RuntimeBuilder::new().with_proactor(driver).build();
    let runtime = runtime.map_err(|error| no_runtime(&error))?;
    info!("the runtime is compio on {:?}", runtime.driver_type());
    Ok(runtime)
}

/// Why there is no runtime. A system that forbids `io_uring`, or has none, does
/// so at the next start too. Any other failure, no memory for example, can pass.
fn no_runtime(error: &io::Error) -> MachineError {
    match error.kind() {
        ErrorKind::PermissionDenied | ErrorKind::Unsupported => broken(format!(
            "the system refuses io_uring ({error}), and parosd runs on nothing else on Linux. \
             In a container, the seccomp profile must allow io_uring_setup, io_uring_enter \
             and io_uring_register. On a host, the sysctl kernel.io_uring_disabled must not forbid them"
        )),
        _ => MachineError::Failed(io::Error::new(
            error.kind(),
            format!("cannot start the runtime: {error}"),
        )),
    }
}

/// The stores are safe against a crash, so a signal ends the machine at
/// once.
async fn until_a_signal(
    settings: &Settings,
    scraped_at: Option<SocketAddr>,
) -> Result<(), MachineError> {
    let stop = pin!(signal(libc::SIGTERM));
    let interrupt = pin!(signal(libc::SIGINT));
    let providers = CompioProviders::new();
    let metrics = MemoryMetrics::new();
    // A clock before 1970 has no date to give.
    if let Ok(date) = SystemTime::now().duration_since(UNIX_EPOCH) {
        STARTED.set(
            &metrics,
            [],
            u64::try_from(date.as_nanos()).unwrap_or(u64::MAX),
        );
    }
    let watch = Reports(found, &metrics);
    let run = pin!(parosd::run(providers.clone(), settings, &watch));
    let scraped = pin!(async {
        if let Some(at) = scraped_at {
            let (network, time, at) = (providers.network(), providers.time(), at.to_string());
            // It warns and tries again when it cannot answer. It ends only when the
            // clock stopped, which ends the machine too.
            let _ = serve(&metrics, network, time, &at, Limits::default()).await;
        }
        pending::<Infallible>().await
    });
    match select(select(run, scraped), select(stop, interrupt)).await {
        Either::Left((Either::Left((error, _)), _)) => Err(error),
        Either::Left((Either::Right((never, _)), _)) => match never {},
        Either::Right((signal, _)) => signal.factor_first().0.map_err(MachineError::Failed),
    }
}

/// How long a new process waits for its address. The kernel closes the socket of
/// the process before it some milliseconds after that one is gone, because
/// `io_uring` still holds it.
const PORT_WAIT: Duration = Duration::from_secs(1);

/// Waits until no other process listens on `listen`.
fn wait_for_port(listen: SocketAddr) -> io::Result<()> {
    let began = Instant::now();
    loop {
        match TcpListener::bind(listen) {
            Err(error) if error.kind() == ErrorKind::AddrInUse && began.elapsed() < PORT_WAIT => {
                std::thread::sleep(Duration::from_millis(5));
            }
            bound => return bound.map(drop),
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_system_that_forbids_io_uring_is_not_tried_again() {
        for errno in [libc::EPERM, libc::EACCES, libc::ENOSYS] {
            let refused = no_runtime(&io::Error::from_raw_os_error(errno));
            assert!(matches!(refused, MachineError::Broken(_)), "{refused}");
        }
        for errno in [libc::ENOMEM, libc::EMFILE, libc::EAGAIN] {
            let failed = no_runtime(&io::Error::from_raw_os_error(errno));
            assert!(matches!(failed, MachineError::Failed(_)), "{failed}");
        }
    }

    #[test]
    fn a_start_waits_for_a_port_that_is_free_a_moment_later() {
        let old = TcpListener::bind("127.0.0.1:0").expect("a free port");
        let listen = old.local_addr().expect("a bound socket");
        let busy = wait_for_port(listen).expect_err("the port has a listener");
        assert_eq!(busy.kind(), ErrorKind::AddrInUse);
        let freed = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            drop(old);
        });
        wait_for_port(listen).expect("the port is free after 50 ms");
        freed.join().expect("the thread only sleeps");
    }
}

//! The command line of the program `parosd`.
//!
//! ```text
//! parosd --listen 127.0.0.1:4501 --data ./cell/1 --cell 127.0.0.1:4501,127.0.0.1:4502
//! ```

use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Parser;
use tracing::level_filters::LevelFilter;

use crate::machine::Settings;
use paros_control::cell::CellId;

/// Runs one machine of a parosd cell.
///
/// The exit code says what to do next. 75: the disk or the network failed,
/// so start the same command again. 70: the same command would fail again.
#[derive(Clone, Debug, PartialEq, Eq, Parser)]
#[command(name = "parosd", version)]
pub struct Flags {
    /// The address of the machine, for ever. The other machines and the
    /// clients reach it there.
    #[arg(long, value_name = "IP:PORT")]
    pub listen: SocketAddr,
    /// The directory of its disk. Each machine has its own.
    #[arg(long, value_name = "DIR")]
    pub data: PathBuf,
    /// The machines of the cell, with commas between them. A machine that
    /// lost its disk asks them for the plan of the cell.
    #[arg(
        long,
        env = "PAROS_CELL",
        value_name = "IP:PORT",
        value_delimiter = ','
    )]
    pub cell: Vec<SocketAddr>,
    /// The id of the cell, as `parosctl status cell` prints it. With it, a new
    /// machine enters no other cell, also when --cell names the wrong machines.
    #[arg(long, env = "PAROS_CELL_ID", value_name = "ID")]
    pub cell_id: Option<CellId>,
    /// Answers the numbers of the machine at http://IP:PORT/metrics, for a
    /// Prometheus server. The port has no credential: use an address that only
    /// your own network reaches. Without it, no such port is open.
    #[arg(long, env = "PAROSD_METRICS", value_name = "IP:PORT")]
    pub metrics: Option<SocketAddr>,
    /// How much the machine logs on stderr: off, error, warn, info, debug or
    /// trace.
    #[arg(
        long,
        env = "PAROSD_LOG",
        value_name = "LEVEL",
        default_value_t = LevelFilter::INFO
    )]
    pub log: LevelFilter,
}

/// Why the flags name no machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BadFlags {
    /// The address has no port, or no IP that another machine can call.
    Listen(SocketAddr),
    /// The address of the metrics has no port, or it is the one of the machine.
    Metrics(SocketAddr),
    /// The directory has no absolute path in UTF-8.
    Data(PathBuf),
}

impl fmt::Display for BadFlags {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Listen(socket) => write!(
                f,
                "--listen {socket} is not an address that another machine can call"
            ),
            Self::Metrics(at) => write!(
                f,
                "--metrics {at} needs a port of its own, and not the one of --listen"
            ),
            Self::Data(dir) => write!(f, "--data {} is not a path in UTF-8", dir.display()),
        }
    }
}

impl std::error::Error for BadFlags {}

impl Flags {
    /// The machine that the flags name. It reads no disk. The directory is
    /// absolute, and the list of the other machines does not hold this one.
    ///
    /// # Errors
    ///
    /// [`BadFlags`] when the address or the directory cannot be the one of a
    /// machine.
    pub fn settings(&self) -> Result<Settings, BadFlags> {
        let listen = self.listen;
        if listen.port() == 0 || listen.ip().is_unspecified() {
            return Err(BadFlags::Listen(listen));
        }
        // Every address of the host has the port of the machine too.
        let taken = |at: SocketAddr| at.port() == 0 || at.port() == listen.port();
        if let Some(at) = self.metrics.filter(|at| taken(*at)) {
            return Err(BadFlags::Metrics(at));
        }
        let bad = || BadFlags::Data(self.data.clone());
        let dir = std::path::absolute(&self.data).map_err(|_| bad())?;
        let dir = dir.to_str().ok_or_else(bad)?;
        let others = self.cell.iter().copied();
        let others = others.filter(|other| *other != listen).collect();
        Ok(Settings {
            cell: self.cell_id,
            ..Settings::new(listen, dir, others)
        })
    }
}

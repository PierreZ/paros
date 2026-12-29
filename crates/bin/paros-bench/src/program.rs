//! One run: the journals, the writers and the report. It takes the providers
//! from its caller, so a simulation runs the same program.

use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use futures::future::{Either, join_all, select, select_all};
use moonpool_core::{LocalTimeProvider, RandomProvider as _};
use moonpool_rpc::RpcProviders;
use paros_client::connect::{Connected, LOCAL, connect};
use paros_client::{
    Client, ClientError, Journal, JournalError, JournalName, NamespacePath, Patience, Receiving,
    TenantName,
};

use crate::plan::{Pace, Plan};
use crate::record::Stream;
use crate::report::{Check, Numbers, Report, Shape, Source};
use crate::target::Target;
use crate::writer::{Writer, Written};
use crate::{Load, Reach, RunArgs};

/// The tenant of the journals of each run.
pub const TENANT: &str = "bench";

/// The patience of a run. A person waits for the report, so a call is not tried for
/// ever.
pub const PATIENCE: Patience = Patience {
    total: Some(Duration::from_secs(30)),
    ..Patience::DEFAULT
};

/// Why a run has no report.
#[derive(Debug)]
pub enum Error {
    /// No node was named.
    NoCell,
    /// The nodes cannot call the address of `--listen`.
    Listen(SocketAddr),
    /// The network of the program failed.
    Network(io::Error),
    /// The cell did not create a journal, or did not open it.
    Client(ClientError),
    /// A writer did not claim its journal.
    Journal(JournalError),
    /// One write of the cell cannot carry a record of this size.
    TooLarge(usize),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoCell => f.write_str(
                "no node is named: name one with --cell or PAROS_CELL, as in 127.0.0.1:4501",
            ),
            Self::Listen(socket) => write!(
                f,
                "--listen {socket} is not an address that a node can call"
            ),
            Self::Network(error) => write!(f, "the network failed: {error}"),
            Self::Client(error) => write!(f, "the cell gave no journal for the run: {error}"),
            Self::Journal(error) => write!(f, "a writer did not claim its journal: {error}"),
            Self::TooLarge(most) => write!(
                f,
                "one write of this cell carries {most} bytes at most: use a smaller --record-bytes"
            ),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::NoCell | Self::Listen(_) | Self::TooLarge(_) => None,
            Self::Network(error) => Some(error),
            Self::Client(error) => Some(error),
            Self::Journal(error) => Some(error),
        }
    }
}

impl From<ClientError> for Error {
    fn from(error: ClientError) -> Self {
        Self::Client(error)
    }
}

/// Runs the load of `args` on its cell. `note` says to a person what goes on.
///
/// The report has no host and no commit: the program knows them.
///
/// # Errors
///
/// The [`Error`] that stopped it before the first record.
pub async fn run<P: RpcProviders>(
    providers: P,
    args: &RunArgs,
    note: impl Fn(&str),
) -> Result<Report, Error> {
    let Reach {
        nodes,
        cell_id,
        listen,
    } = &args.reach;
    if nodes.is_empty() {
        return Err(Error::NoCell);
    }
    let listen = listen.unwrap_or(LOCAL);
    if listen.ip().is_unspecified() {
        return Err(Error::Listen(listen));
    }
    let connected = connect(providers.clone(), listen, nodes.clone(), PATIENCE).await;
    let Connected { client, driver, .. } = connected.map_err(Error::Network)?;
    if let Some(cell) = cell_id {
        // These calls worked with no cell yet, so none is kept.
        let _ = client.calls().keep_to(*cell);
    }
    let work = drive(&client, args, Pace::Open, |journal| journal, note);
    match select(pin!(work), pin!(driver.run())).await {
        Either::Left((report, _)) => report,
        Either::Right((error, _)) => Err(Error::Network(error)),
    }
}

/// As [`run`], with a client that runs already. The load calls each journal
/// through what `wrap` makes of it, and `pace` plans its records.
///
/// # Errors
///
/// As [`run`].
pub async fn drive<'a, P: RpcProviders, T: Target>(
    client: &'a Client<P>,
    args: &RunArgs,
    pace: Pace,
    wrap: impl Fn(Journal<'a, P>) -> T,
    note: impl Fn(&str),
) -> Result<Report, Error> {
    let opened = open(client, args, pace).await?;
    let (mut names, mut roles, mut receiving) = (Vec::new(), Vec::new(), Vec::new());
    for one in opened {
        names.push(one.name);
        roles.push((one.writer, wrap(one.journal)));
        receiving.push(Box::pin(one.receiving.run()));
    }
    let clock = client.calls().providers().time();
    let work = measure(clock, roles, || {
        note(&format!("Writes {} for {:?}", names.join(", "), args.end()));
    });
    let ended = match select(pin!(work), select_all(receiving)).await {
        Either::Left((ended, _)) => ended.map_err(Error::Journal)?,
        Either::Right(((error, ..), _)) => return Err(Error::Network(error)),
    };
    Ok(report(args, names, ended))
}

/// A journal of the run, and who writes it.
struct Opened<'a, P: RpcProviders> {
    name: String,
    writer: Writer,
    journal: Journal<'a, P>,
    receiving: Receiving<P>,
}

/// Creates the tenant of the runs when it is missing, and a journal for each
/// writer.
async fn open<'a, P: RpcProviders>(
    client: &'a Client<P>,
    args: &RunArgs,
    pace: Pace,
) -> Result<Vec<Opened<'a, P>>, Error> {
    let run: u64 = client.calls().providers().random().random();
    let (tenant, prefix) = names(args, run);
    match client.create_tenant(&tenant).await {
        Ok(_) | Err(ClientError::NameTaken) => {}
        Err(error) => return Err(error.into()),
    }
    let path = NamespacePath::default_of(tenant);
    let namespace = client.namespace(path.clone());
    let mut opened = Vec::new();
    for writer in 0..args.writers {
        let name = if args.writers == 1 {
            prefix.clone()
        } else {
            name_of(&format!("{prefix}-{writer}"))
        };
        namespace.create(&name).await?;
        let limits = namespace.describe(&name).await?.config().tunables;
        if args.record_bytes > limits.write_bytes {
            return Err(Error::TooLarge(limits.write_bytes));
        }
        let (journal, receiving) = namespace.journal(&name).await?;
        let shared = (args.writers, args.max_rate);
        opened.push(Opened {
            name: format!("{path}/{name}"),
            writer: Writer {
                stream: Stream {
                    run,
                    seed: args.seed,
                    writer,
                    bytes: args.record_bytes,
                },
                plan: Plan::new(pace, args.seed, writer, shared, args.end()),
                most: limits
                    .write_records
                    .min(limits.write_bytes / args.record_bytes),
                counts: (args.warmup, args.end()),
            },
            journal,
            receiving,
        });
    }
    Ok(opened)
}

/// The tenant of every run, and the name of the journal of the run `run`.
fn names(args: &RunArgs, run: u64) -> (TenantName, JournalName) {
    let tenant = TenantName::new(TENANT).expect("it is a name");
    let load = args.load.name();
    (tenant, name_of(&format!("{load}-{}-{run:016x}", args.seed)))
}

fn name_of(text: &str) -> JournalName {
    JournalName::new(text).expect("a load, two numbers and a writer fit a name")
}

/// What a writer did, and what the read of its journal gave.
type Ended = (Written, Result<u64, (u64, String)>);

/// Claims the journals, runs every writer from one moment on, and then reads the
/// journals back. `starts` hears of that moment.
async fn measure<T: Target>(
    clock: &impl LocalTimeProvider,
    roles: Vec<(Writer, T)>,
    starts: impl FnOnce(),
) -> Result<Vec<Ended>, JournalError> {
    let claims = roles.into_iter().map(async |(writer, mut target)| {
        let first = target.take_over().await?.next_seq;
        Ok((writer, first, target))
    });
    let claimed = join_all(claims).await.into_iter();
    let claimed: Vec<_> = claimed.collect::<Result<_, JournalError>>()?;
    starts();
    let start = clock.now();
    let writers = claimed
        .into_iter()
        .map(async |(writer, first, mut target)| {
            let written = writer.run(clock, start, first, &mut target).await;
            (writer, first, target, written)
        });
    // A read of one writer never slows the writes of another one.
    let written = join_all(writers).await.into_iter();
    let checks = written.map(async |(writer, first, mut target, written)| {
        let checked = writer.check(&written, first, &mut target).await;
        (written, checked)
    });
    Ok(join_all(checks).await)
}

fn report(args: &RunArgs, journals: Vec<String>, ended: Vec<Ended>) -> Report {
    let mut write = Numbers::default();
    let mut check = Check::default();
    let mut stopped = Vec::new();
    for (name, (written, checked)) in journals.iter().zip(ended) {
        write.add(&written.numbers);
        stopped.extend(written.stopped.map(|why| format!("{name}: {why}")));
        check.records += checked.unwrap_or_else(|(right, why)| {
            check.wrong.push(format!("{name}: {why}"));
            right
        });
    }
    let ms = |time: Duration| u64::try_from(time.as_millis()).unwrap_or(u64::MAX);
    Report {
        runs: vec![Source {
            seed: args.seed,
            journals,
            nodes: args.reach.nodes.iter().map(SocketAddr::to_string).collect(),
            commit: None,
            host: None,
        }],
        shape: Shape {
            load: args.load.name().to_owned(),
            writers: args.writers,
            record_bytes: args.record_bytes,
            rate: args.max_rate,
            warmup_ms: ms(args.warmup),
            duration_ms: ms(args.duration),
        },
        write,
        stopped,
        check,
    }
}

impl RunArgs {
    /// The end of the plan, from the start of the run.
    fn end(&self) -> Duration {
        self.warmup + self.duration
    }
}

impl Load {
    /// Its name on the command line, in a report and in the name of a journal.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::AppendOnly => "append-only",
        }
    }
}

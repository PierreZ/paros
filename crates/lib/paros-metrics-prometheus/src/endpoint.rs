//! The endpoint that a Prometheus server scrapes.

use std::convert::Infallible;
use std::io;
use std::time::Duration;

use futures::future::{Either, select};
use futures::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use futures::stream::{FuturesUnordered, StreamExt as _};
use moonpool_core::{LocalNetworkProvider, LocalTcpListener, LocalTimeProvider, TimeError};
use paros_metrics::MemoryMetrics;
use tracing::{info, warn};

use crate::text::{CONTENT_TYPE, text};

/// What one scraper can take from the program.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// The bytes of a request, up to the empty line that ends it.
    pub request: usize,
    /// The life of a connection, from the accept to the last byte of the
    /// answer.
    pub connection: Duration,
    /// How many connections are open at one time. The next one waits.
    pub connections: usize,
    /// The wait before the endpoint listens again after a failure.
    pub retry: Duration,
}

impl Default for Limits {
    /// A Prometheus server sends some hundred bytes, and gives up after 10
    /// seconds.
    fn default() -> Self {
        Self {
            request: 8 * 1024,
            connection: Duration::from_secs(10),
            connections: 8,
            retry: Duration::from_secs(5),
        }
    }
}

/// Answers `GET /metrics` at `address` with the numbers of `metrics`, one
/// request for each connection.
///
/// It runs beside the work of a program, and it never ends the program: when
/// it cannot listen, it logs, waits and tries again. No scraper holds it for
/// longer than the [`Limits`].
///
/// It returns only when the clock is shut down.
pub async fn serve<N: LocalNetworkProvider, T: LocalTimeProvider>(
    metrics: &MemoryMetrics,
    network: &N,
    time: &T,
    address: &str,
    limits: Limits,
) -> TimeError {
    loop {
        let Err(error) = listen(metrics, network, time, address, limits).await;
        warn!(
            "no metrics at {address}, the next try is in {:?}: {error}",
            limits.retry
        );
        if let Err(error) = LocalTimeProvider::sleep(time, limits.retry).await {
            return error;
        }
    }
}

/// Listens until the network fails. The end closes every open connection, so
/// an endpoint with no file left gives its own back.
async fn listen<N: LocalNetworkProvider, T: LocalTimeProvider>(
    metrics: &MemoryMetrics,
    network: &N,
    time: &T,
    address: &str,
    limits: Limits,
) -> io::Result<Infallible> {
    let listener = LocalNetworkProvider::bind(network, address).await?;
    info!("metrics at http://{address}/metrics");
    let mut open = FuturesUnordered::new();
    loop {
        while open.len() >= limits.connections {
            open.next().await;
        }
        // The accept is never dropped before it ends: on a runtime such as
        // compio, a dropped one can take a connection with it.
        let mut accept = std::pin::pin!(LocalTcpListener::accept(&listener));
        let accepted = loop {
            if open.is_empty() {
                break accept.await;
            }
            match select(accept.as_mut(), open.next()).await {
                Either::Left((accepted, _)) => break accepted,
                Either::Right(_) => {}
            }
        };
        let (stream, _) = accepted?;
        // A scraper that is too slow, or gone, gets no answer. That is its
        // own failure, and Prometheus shows it as `up == 0`.
        open.push(LocalTimeProvider::timeout(
            time,
            limits.connection,
            answer(metrics, stream, limits.request),
        ));
    }
}

/// Reads one request and answers it.
async fn answer<S: AsyncRead + AsyncWrite + Unpin>(
    metrics: &MemoryMetrics,
    mut stream: S,
    limit: usize,
) -> io::Result<()> {
    let request = read_request(&mut stream, limit).await?;
    let (status, more, body) = match judge(request.as_deref().unwrap_or_default()) {
        Asked::Metrics => ("200 OK", "", text(&metrics.families())),
        Asked::OtherPath => ("404 Not Found", "", "the numbers are at /metrics\n".into()),
        Asked::OtherMethod => (
            "405 Method Not Allowed",
            "Allow: GET\r\n",
            "only GET reads the numbers\n".into(),
        ),
        Asked::Nonsense => (
            "400 Bad Request",
            "",
            "this is not an HTTP request\n".into(),
        ),
    };
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {CONTENT_TYPE}\r\nContent-Length: {}\r\n{more}Connection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(body.as_bytes()).await?;
    stream.flush().await?;
    stream.close().await?;
    if request.is_none() {
        // To drop a stream with bytes that nobody read resets the connection,
        // and the scraper loses the answer. The time limit ends this too.
        let mut rest = [0; 1024];
        while stream.read(&mut rest).await? > 0 {}
    }
    Ok(())
}

/// Reads up to the empty line that ends the head of a request, up to the end
/// of the stream. `None` is a head over `limit`, with a rest that is not read.
async fn read_request<S: AsyncRead + Unpin>(
    stream: &mut S,
    limit: usize,
) -> io::Result<Option<Vec<u8>>> {
    let mut request = Vec::new();
    let mut chunk = [0; 1024];
    while !ends(&request) && request.len() <= limit {
        match stream.read(&mut chunk).await? {
            0 => break,
            read => request.extend_from_slice(&chunk[..read]),
        }
    }
    Ok((request.len() <= limit).then_some(request))
}

fn ends(request: &[u8]) -> bool {
    request.windows(4).any(|four| four == b"\r\n\r\n")
}

#[derive(Debug, PartialEq, Eq)]
enum Asked {
    Metrics,
    OtherPath,
    OtherMethod,
    /// It is not HTTP/1, it has no end, or it is too large.
    Nonsense,
}

fn judge(request: &[u8]) -> Asked {
    let line = request.split(|byte| *byte == b'\r').next();
    let line = line.and_then(|line| std::str::from_utf8(line).ok());
    let words: Vec<&str> = line.unwrap_or_default().split(' ').collect();
    match words[..] {
        [method, target, "HTTP/1.0" | "HTTP/1.1"] if ends(request) => {
            // A scrape can carry parameters, and they change nothing.
            let path = target.split('?').next();
            match (method, path) {
                (_, path) if path != Some("/metrics") => Asked::OtherPath,
                ("GET", _) => Asked::Metrics,
                _ => Asked::OtherMethod,
            }
        }
        _ => Asked::Nonsense,
    }
}

//! The endpoint that a Prometheus server scrapes.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::future::poll_fn;
use std::io::{self, ErrorKind};
use std::num::NonZeroUsize;
use std::pin::{Pin, pin};
use std::task::Context;
use std::time::Duration;

use futures::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use moonpool_core::{LocalNetworkProvider, LocalTcpListener, LocalTimeProvider, TimeError};
use paros_metrics::MemoryMetrics;
use tracing::{info, warn};

use crate::text::{CONTENT_TYPE, text};

/// What one scraper can take from the program.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// The bytes of a request, up to the empty line that ends it.
    pub request: usize,
    /// The bytes after the head of a request, which the endpoint reads and
    /// drops. A scraper that sends without end takes no more of the thread.
    pub rest: usize,
    /// The life of a connection, from the accept to the last byte of the
    /// answer.
    pub connection: Duration,
    /// How many connections are open at one time. The next one closes the
    /// oldest, which had the most time: silent scrapers cannot keep a good one
    /// out.
    pub connections: NonZeroUsize,
    /// The wait before the endpoint listens again after a failure.
    pub retry: Duration,
}

impl Default for Limits {
    /// A Prometheus server sends some hundred bytes, and gives up after 10
    /// seconds.
    fn default() -> Self {
        Self {
            request: 8 * 1024,
            rest: 64 * 1024,
            connection: Duration::from_secs(10),
            connections: const { NonZeroUsize::new(8).unwrap() },
            retry: Duration::from_secs(5),
        }
    }
}

/// Answers `GET /metrics` at `address` with the numbers of `metrics`, one
/// request for each connection.
///
/// It runs beside the work of a program, and it never ends the program: when
/// it cannot listen, it logs, waits and tries again. A scraper takes no more
/// than the [`Limits`].
///
/// It returns only when it cannot wait, because the clock is shut down.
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
    let mut open = VecDeque::new();
    loop {
        // An accept that waits is kept until it ends: its trait does not
        // promise that a dropped one loses no connection.
        let mut accept = pin!(LocalTcpListener::accept(&listener));
        let accepted = poll_fn(|cx| {
            poll_open(&mut open, cx);
            accept.as_mut().poll(cx)
        });
        let stream = match accepted.await {
            Ok((stream, _)) => stream,
            // One peer left before its turn. The others stay.
            Err(error) if is_of_one_peer(&error) => continue,
            Err(error) => return Err(error),
        };
        if open.len() >= limits.connections.get() {
            open.pop_front();
        }
        // A scraper that is too slow, or gone, gets no answer. That is its
        // own failure, and Prometheus shows it as `up == 0`.
        open.push_back(Box::pin(LocalTimeProvider::timeout(
            time,
            limits.connection,
            answer(metrics, stream, limits),
        )));
    }
}

/// Moves each open connection on, and takes out the ones that ended.
fn poll_open<F: Future>(open: &mut VecDeque<Pin<Box<F>>>, cx: &mut Context<'_>) {
    open.retain_mut(|answer| answer.as_mut().poll(cx).is_pending());
}

fn is_of_one_peer(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset | ErrorKind::Interrupted
    )
}

/// Reads one request and answers it.
async fn answer<S: AsyncRead + AsyncWrite + Unpin>(
    metrics: &MemoryMetrics,
    mut stream: S,
    limits: Limits,
) -> io::Result<()> {
    let request = read_request(&mut stream, limits.request).await?;
    let (status, more, body) = match judge(&request) {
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
    // To drop a stream with bytes that nobody read resets the connection, and
    // the scraper loses the answer. So this reads until the scraper leaves, or
    // until a limit.
    let mut rest = stream.take(limits.rest as u64);
    let mut chunk = [0; 1024];
    while rest.read(&mut chunk).await? > 0 {}
    Ok(())
}

/// Reads up to the empty line that ends the head of a request, up to the end
/// of the stream. A head over `limit` has no end here.
async fn read_request<S: AsyncRead + Unpin>(stream: &mut S, limit: usize) -> io::Result<Vec<u8>> {
    let mut request = Vec::new();
    let mut chunk = [0; 1024];
    while !ends(&request) && request.len() <= limit {
        match stream.read(&mut chunk).await? {
            0 => break,
            read => request.extend_from_slice(&chunk[..read]),
        }
    }
    request.truncate(limit);
    Ok(request)
}

/// A line may end with `\n` alone.
fn ends(request: &[u8]) -> bool {
    request.windows(4).any(|four| four == b"\r\n\r\n")
        || request.windows(2).any(|two| two == b"\n\n")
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
    let line = request.split(|byte| *byte == b'\n').next();
    let line = line.and_then(|line| std::str::from_utf8(line).ok());
    let words: Vec<&str> = line.unwrap_or_default().trim_end().split(' ').collect();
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

#[cfg(test)]
mod tests {
    use std::task::Poll;

    use futures::FutureExt as _;

    use super::*;

    /// A scraper that sends without end: a read of it is always ready.
    struct Endless {
        head: &'static [u8],
        read: usize,
    }

    impl AsyncRead for Endless {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buffer: &mut [u8],
        ) -> Poll<io::Result<usize>> {
            buffer.fill(b'x');
            let head = self.head.len().min(buffer.len());
            buffer[..head].copy_from_slice(&self.head[..head]);
            self.head = &self.head[head..];
            self.read += buffer.len();
            assert!(self.read < 1_000_000, "the endpoint reads without end");
            Poll::Ready(Ok(buffer.len()))
        }
    }

    impl AsyncWrite for Endless {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(bytes.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[test]
    fn a_request_with_no_end_is_cut() {
        let limits = Limits::default();
        for head in [b"".as_slice(), b"GET /metrics HTTP/1.1\r\n\r\n"] {
            let mut stream = Endless { head, read: 0 };
            let done = answer(&MemoryMetrics::new(), &mut stream, limits).now_or_never();
            assert!(matches!(done, Some(Ok(()))), "{done:?}");
            // One read may pass the limit of the head.
            assert!(stream.read <= limits.request + limits.rest + 1024);
        }
    }
}

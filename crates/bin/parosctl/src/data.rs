//! What `write`, `claim`, `release` and `read` do to a journal, and the text
//! that they print.

use std::fmt::Write as _;
use std::future::poll_fn;
use std::pin::pin;
use std::time::Duration;

use futures::FutureExt as _;
use futures::future::{Either, select};
use moonpool_core::LocalTimeProvider as _;
use moonpool_rpc::RpcProviders;
use paros_client::{
    Client, Description, Journal, JournalError, NamespacePath, Seq, Value, WriteLimits,
};
use paros_journal::handle::CallError;

use crate::program::SILENCE;
use crate::show::Writer;
use crate::terminal::Terminal;
use crate::{CommandError, JournalPath, Range};

/// How often `read --follow` looks for new records at the end of a journal.
const LOOK: Duration = Duration::from_millis(250);

/// The longest that `show` waits for the journal, so that it still prints the
/// machines of a journal that does not answer.
const WRITER: Duration = Duration::from_secs(3);

/// Writes `records` at the end of `path`, in one write.
pub(crate) async fn write<P: RpcProviders>(
    client: &Client<P>,
    terminal: &impl Terminal,
    path: &JournalPath,
    records: &[String],
) -> Result<(), CommandError> {
    let values = records.iter().map(|record| Value::from(record.as_bytes()));
    let values: Vec<Value> = values.collect();
    on_journal(client, path, async |journal| {
        write_one(terminal, journal, path, values).await
    })
    .await
}

/// Writes each record of the input of `terminal`, until its end. The records
/// that are there at the same time go in one write.
pub(crate) async fn write_input<P: RpcProviders>(
    client: &Client<P>,
    terminal: &impl Terminal,
    path: &JournalPath,
) -> Result<(), CommandError> {
    let limits = WriteLimits::DEFAULT;
    let [most, bytes] =
        [limits.records, limits.bytes].map(|n| usize::try_from(n).unwrap_or(usize::MAX));
    let record = || poll_fn(|context| terminal.poll_record(context));
    on_journal(client, path, async |journal| {
        // A record that did not fit in the write before.
        let mut held: Option<Vec<u8>> = None;
        let mut lines = 0;
        loop {
            let first = if let Some(first) = held.take() {
                first
            } else {
                terminal.idle(true);
                let first = record().await;
                terminal.idle(false);
                let Some(first) = first else { break };
                first.map_err(CommandError::Terminal)?
            };
            lines += 1;
            if first.len() > bytes {
                return Err(CommandError::LineTooLarge(lines));
            }
            let mut size = first.len();
            let mut values = vec![Value::from(first)];
            while values.len() < most
                && let Some(Some(next)) = record().now_or_never()
            {
                let next = next.map_err(CommandError::Terminal)?;
                size += next.len();
                if size > bytes {
                    held = Some(next);
                    break;
                }
                values.push(Value::from(next));
            }
            lines += values.len() as u64 - 1;
            write_one(terminal, journal, path, values).await?;
        }
        if lines == 0 {
            terminal.note("No record came: nothing is written\n");
        }
        Ok(())
    })
    .await
}

/// One write, and what it prints.
async fn write_one<P: RpcProviders>(
    terminal: &impl Terminal,
    journal: &mut Journal<'_, P>,
    path: &JournalPath,
    values: Vec<Value>,
) -> Result<(), CommandError> {
    let count = values.len() as u64;
    let at = journal.append(values).await.map_err(|error| match error {
        JournalError::NoAnswer => CommandError::MaybeWritten,
        JournalError::Claimed => CommandError::Claimed(path.clone()),
        error => error.into(),
    })?;
    let printed = terminal.print(&committed(at, count));
    printed.map_err(CommandError::Terminal)
}

/// Claims `path`, whoever writes it now.
pub(crate) async fn claim<P: RpcProviders>(
    client: &Client<P>,
    path: &JournalPath,
) -> Result<String, CommandError> {
    on_journal(client, path, async |journal| {
        journal.take_over().await.map_err(maybe_done)?;
        Ok(format!(
            "The journal `{path}' is claimed. `parosctl release {path}' opens it to everyone\n"
        ))
    })
    .await
}

/// Opens `path` to everyone, whoever claimed it.
pub(crate) async fn release<P: RpcProviders>(
    client: &Client<P>,
    path: &JournalPath,
) -> Result<String, CommandError> {
    on_journal(client, path, async |journal| {
        let Some(writer) = journal.view().await?.leader else {
            return Ok(format!("Nobody claimed the journal `{path}'\n"));
        };
        match journal.release(writer).await.map_err(maybe_done)?.leader {
            None => Ok(format!("Everyone can write the journal `{path}'\n")),
            Some(_) => Err(JournalError::Busy.into()),
        }
    })
    .await
}

fn maybe_done(error: JournalError) -> CommandError {
    match error {
        JournalError::NoAnswer | JournalError::Open(_) => CommandError::MaybeDone,
        error => error.into(),
    }
}

/// Who writes `journal`. It asks one node after the other, for at most
/// [`WRITER`] and half of the patience of `client`: the time of the command
/// is longer than that patience.
pub(crate) async fn writer<P: RpcProviders>(client: &Client<P>, journal: &Description) -> Writer {
    let mut config = journal.config();
    let wait = WRITER.min(client.calls().patience().total / 2);
    config.tunables.call_timeout = WRITER / 3;
    let Ok((handle, receiver)) = client.handle(config) else {
        return Writer::Unknown;
    };
    let asks = async {
        loop {
            match handle.read(Seq(0), 1).await {
                Ok(page) => return Writer::of(&page.view),
                Err(CallError::Truncated(view)) => return Writer::of(&view),
                Err(CallError::Unknown) => {}
                Err(_) => return Writer::Unknown,
            }
        }
    };
    let time = client.calls().providers().time();
    let asks = time.timeout(wait, asks);
    match select(pin!(asks), pin!(receiver.run())).await {
        Either::Left((Ok(writer), _)) => writer,
        Either::Left((Err(_), _)) | Either::Right(_) => Writer::Unknown,
    }
}

/// Prints the records of `path` that `range` names. Without
/// [`Range::follow`] it ends at the end that the journal has when the command
/// starts.
pub(crate) async fn read<P: RpcProviders>(
    client: &Client<P>,
    terminal: &impl Terminal,
    path: &JournalPath,
    range: &Range,
) -> Result<(), CommandError> {
    let time = client.calls().providers().time();
    on_journal(client, path, async |journal| {
        let view = journal.view().await?;
        let start = range.from.map_or(view.first_seq, Seq);
        if start < view.first_seq {
            return Err(JournalError::Trimmed(view.first_seq).into());
        }
        let last = |from: Seq, count: u64| Seq(from.0.saturating_add(count));
        let mut end = if range.follow {
            Seq(u64::MAX)
        } else {
            view.next_seq
        };
        if let Some(limit) = range.limit {
            end = end.min(last(start, limit));
        }
        let mut at = start;
        // A person who follows a journal waits as long as it takes.
        terminal.idle(range.follow);
        let mut away = false;
        while at < end {
            // Each page is printed at once: it is the progress of the command.
            let read = pin!(journal.read_page(at, end));
            let read = match select(read, pin!(time.sleep(SILENCE))).await {
                Either::Left((read, _)) => read,
                Either::Right((_, read)) => {
                    if range.follow && !away {
                        away = true;
                        terminal.note(&format!(
                            "The journal `{path}' does not answer: the command waits for it\n"
                        ));
                    }
                    read.await
                }
            };
            let records = match read {
                Err(JournalError::NoAnswer | JournalError::Open(_)) if range.follow => continue,
                read => read?,
            };
            if away {
                away = false;
                terminal.note(&format!("The journal `{path}' answers again\n"));
            }
            if records.is_empty() {
                if !range.follow {
                    break;
                }
                let paused = time.sleep(LOOK).await;
                paused.map_err(|error| CommandError::Network(std::io::Error::other(error)))?;
                continue;
            }
            at = last(at, records.len() as u64);
            let printed = terminal.print(&lines(&records));
            printed.map_err(CommandError::Terminal)?;
        }
        if at == start {
            terminal.note(&match range.from {
                Some(from) if view.first_seq < view.next_seq => {
                    format!("The journal `{path}' has no records from position {from}\n")
                }
                _ => format!("The journal `{path}' has no records\n"),
            });
        }
        Ok(())
    })
    .await
}

/// Opens the journal of `path`, and runs `work` on it.
async fn on_journal<P: RpcProviders, T>(
    client: &Client<P>,
    path: &JournalPath,
    work: impl AsyncFnOnce(&mut Journal<'_, P>) -> Result<T, CommandError>,
) -> Result<T, CommandError> {
    let tenant = client.namespace(NamespacePath::default_of(path.tenant.clone()));
    let opened = tenant.journal(&path.journal).await;
    let (mut journal, receiving) = opened.map_err(|error| CommandError::of(error, path))?;
    match select(pin!(work(&mut journal)), pin!(receiving.run())).await {
        Either::Left((ended, _)) => ended,
        Either::Right((error, _)) => Err(CommandError::Network(error)),
    }
}

/// What `write` prints for `count` records from the position `at`.
#[must_use]
pub fn committed(at: Seq, count: u64) -> String {
    match count {
        1 => format!("Committed (position {})\n", at.0),
        _ => format!("Committed (positions {} to {})\n", at.0, at.0 + count - 1),
    }
}

/// What `read` prints: one line for each record.
#[must_use]
pub fn lines(records: &[Value]) -> String {
    let mut text = String::new();
    for record in records {
        text.push_str(&escaped(record.as_bytes()));
        text.push('\n');
    }
    text
}

/// `record` as text, in the way of `fdbcli`: a byte that is no text in UTF-8
/// or that is a control character is `\xNN`, and a backslash is `\\`.
#[must_use]
pub fn escaped(record: &[u8]) -> String {
    let mut text = String::with_capacity(record.len());
    let bytes = |text: &mut String, bytes: &[u8]| {
        for byte in bytes {
            write!(text, "\\x{byte:02x}").expect("a String takes every text");
        }
    };
    for chunk in record.utf8_chunks() {
        for letter in chunk.valid().chars() {
            match letter {
                '\\' => text.push_str("\\\\"),
                letter if letter.is_control() => {
                    bytes(&mut text, letter.encode_utf8(&mut [0; 4]).as_bytes());
                }
                letter => text.push(letter),
            }
        }
        bytes(&mut text, chunk.invalid());
    }
    text
}

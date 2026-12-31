//! What `write`, `claim`, `release` and `read` do to a journal, and the text that they print.

use std::fmt::Write as _;
use std::future::poll_fn;
use std::pin::pin;
use std::time::Duration;

use futures::FutureExt as _;
use futures::future::{Either, select};
use moonpool_core::LocalTimeProvider as _;
use moonpool_rpc::RpcProviders;
use paros_client::{Client, Journal, JournalError, Owner, Seq, Value, WriteLimits};
use serde_json::json;

use crate::program::SILENCE;
use crate::terminal::Terminal;
use crate::{Answer, CommandError, JournalPath, Out, Range};

/// How often `read --follow` looks for new records at the end of a journal.
const LOOK: Duration = Duration::from_millis(250);

fn failed(path: &JournalPath, error: JournalError) -> CommandError {
    CommandError::Journal(Box::new(path.clone()), error)
}

/// Writes `records` at the end of `path`, in one write.
pub(crate) async fn write<P: RpcProviders, T: Terminal>(
    client: &Client<P>,
    out: &Out<'_, T>,
    path: &JournalPath,
    records: &[String],
) -> Result<(), CommandError> {
    let values = records.iter().map(|record| Value::from(record.as_bytes()));
    let values: Vec<Value> = values.collect();
    on_journal(client, path, async |journal| {
        write_one(out, path, journal, values).await
    })
    .await
}

/// Writes each record of the input of `terminal`, until its end. The records
/// that are there at the same time go in one write.
pub(crate) async fn write_input<P: RpcProviders, T: Terminal>(
    client: &Client<P>,
    out: &Out<'_, T>,
    path: &JournalPath,
) -> Result<(), CommandError> {
    let limits = WriteLimits::DEFAULT;
    let [most, bytes] =
        [limits.records, limits.bytes].map(|n| usize::try_from(n).unwrap_or(usize::MAX));
    let record = || poll_fn(|context| out.terminal.poll_record(context));
    on_journal(client, path, async |journal| {
        // A record that did not fit in the write before.
        let mut held: Option<Vec<u8>> = None;
        let mut lines = 0;
        loop {
            let first = if let Some(first) = held.take() {
                first
            } else {
                out.terminal.idle(true);
                let first = record().await;
                out.terminal.idle(false);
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
            write_one(out, path, journal, values).await?;
        }
        if lines == 0 {
            out.terminal.note("No record came: nothing is written\n");
            if out.json {
                let nothing = json!({"journal": path.to_string(), "records": 0});
                let printed = out.terminal.print(&format!("{nothing}\n"));
                printed.map_err(CommandError::Terminal)?;
            }
        }
        Ok(())
    })
    .await
}

/// One write, and what it prints.
async fn write_one<P: RpcProviders, T: Terminal>(
    out: &Out<'_, T>,
    path: &JournalPath,
    journal: &mut Journal<'_, P>,
    values: Vec<Value>,
) -> Result<(), CommandError> {
    let count = values.len() as u64;
    let start = out.clock();
    let at = journal.append(values).await.map_err(|error| match error {
        JournalError::NoAnswer => CommandError::MaybeWritten(path.clone()),
        JournalError::Claimed => CommandError::Claimed(path.clone()),
        error => failed(path, error),
    })?;
    out.say(&committed(
        path,
        at,
        count,
        out.clock().saturating_sub(start).as_millis(),
    ))
}

/// Claims `path`, whoever writes it now.
pub(crate) async fn claim<P: RpcProviders, T: Terminal>(
    client: &Client<P>,
    out: &Out<'_, T>,
    path: &JournalPath,
) -> Result<(), CommandError> {
    let start = out.clock();
    on_journal(client, path, async |journal| {
        let taken = journal.take_over().await;
        taken.map_err(|error| maybe_done(path, error))?;
        let millis = out.clock().saturating_sub(start).as_millis();
        out.say(&Answer {
            text: format!(
                "Journal {path} claimed ({millis} ms)\n\
                 Writes are refused until: parosctl journal release {path}\n"
            ),
            json: json!({"journal": path.to_string(), "writer": writer(true), "millis": millis}),
        })
    })
    .await
}

/// Opens `path` to everyone, whoever claimed it.
pub(crate) async fn release<P: RpcProviders, T: Terminal>(
    client: &Client<P>,
    out: &Out<'_, T>,
    path: &JournalPath,
) -> Result<(), CommandError> {
    let start = out.clock();
    on_journal(client, path, async |journal| {
        // The one of an election has no leader, and still nobody but paros writes it.
        if journal.owner() == Owner::Paros {
            return Err(failed(path, JournalError::OfParos));
        }
        let view = journal.view().await;
        let leader = view.map_err(|error| failed(path, error))?.leader;
        if let Some(leader) = leader {
            let view = journal.release(leader).await;
            let view = view.map_err(|error| maybe_done(path, error))?;
            if view.leader.is_some() {
                return Err(failed(path, JournalError::Busy));
            }
        }
        let millis = out.clock().saturating_sub(start).as_millis();
        let text = match leader {
            Some(_) => format!("Journal {path} released, everyone can write it ({millis} ms)\n"),
            None => {
                format!("Journal {path} was not claimed, everyone can write it ({millis} ms)\n")
            }
        };
        out.say(&Answer {
            text,
            json: json!({
                "journal": path.to_string(),
                "writer": writer(false),
                "was_claimed": leader.is_some(),
                "millis": millis,
            }),
        })
    })
    .await
}

fn maybe_done(path: &JournalPath, error: JournalError) -> CommandError {
    match error {
        JournalError::NoAnswer | JournalError::Open(_) => CommandError::MaybeDone(path.clone()),
        error => failed(path, error),
    }
}

/// Who writes a journal, for a program.
pub(crate) fn writer(claimed: bool) -> &'static str {
    if claimed { "claimed" } else { "everyone" }
}

/// Prints the records of `path` that `range` names. Without
/// [`Range::follow`] it ends at the end that the journal has when the command
/// starts.
pub(crate) async fn read<P: RpcProviders, T: Terminal>(
    client: &Client<P>,
    out: &Out<'_, T>,
    path: &JournalPath,
    range: &Range,
) -> Result<(), CommandError> {
    let time = client.calls().providers().time();
    on_journal(client, path, async |journal| {
        let view = journal.view().await;
        let view = view.map_err(|error| failed(path, error))?;
        let start = range.from.map_or(view.first_seq, Seq);
        if start < view.first_seq {
            return Err(failed(path, JournalError::Trimmed(view.first_seq)));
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
        out.terminal.idle(range.follow);
        let mut away = false;
        while at < end {
            // Each page is printed at once: it is the progress of the command.
            let read = pin!(journal.read_page(at, end));
            let read = match select(read, pin!(time.sleep(SILENCE))).await {
                Either::Left((read, _)) => read,
                Either::Right((_, read)) => {
                    if range.follow && !away {
                        away = true;
                        out.terminal.note(&format!(
                            "Journal {path} does not answer: the command waits for it\n"
                        ));
                    }
                    read.await
                }
            };
            let records = match read {
                Err(JournalError::NoAnswer | JournalError::Open(_)) if range.follow => continue,
                read => read.map_err(|error| failed(path, error))?,
            };
            if away {
                away = false;
                out.terminal
                    .note(&format!("Journal {path} answers again\n"));
            }
            if records.is_empty() {
                if !range.follow {
                    break;
                }
                let paused = time.sleep(LOOK).await;
                paused.map_err(|error| CommandError::Network(std::io::Error::other(error)))?;
                continue;
            }
            let from = at;
            at = last(at, records.len() as u64);
            let text = if out.json {
                objects(from, &records)
            } else if out.terminal.person() {
                let title = if from == start {
                    "POSITION  RECORD\n"
                } else {
                    ""
                };
                format!("{title}{}", numbered(from, &records))
            } else {
                lines(&records)
            };
            let printed = out.terminal.print(&text);
            printed.map_err(CommandError::Terminal)?;
        }
        if at == start {
            out.terminal.note(&match range.from {
                Some(from) if view.first_seq < view.next_seq => {
                    format!("Journal {path} has no records from position {from} on\n")
                }
                _ => format!("Journal {path} has no records\n"),
            });
        }
        Ok(())
    })
    .await
}

/// Opens the journal of `path`, and runs `work` on it.
pub(crate) async fn on_journal<P: RpcProviders, T>(
    client: &Client<P>,
    path: &JournalPath,
    work: impl AsyncFnOnce(&mut Journal<'_, P>) -> Result<T, CommandError>,
) -> Result<T, CommandError> {
    let namespace = client.namespace(path.of.clone());
    let opened = namespace.journal(&path.journal).await;
    let (mut journal, receiving) = opened.map_err(|error| CommandError::of(error, path))?;
    match select(pin!(work(&mut journal)), pin!(receiving.run())).await {
        Either::Left((ended, _)) => ended,
        Either::Right((error, _)) => Err(CommandError::Network(error)),
    }
}

/// What `write` prints for `count` records from the position `at`.
#[must_use]
pub fn committed(path: &JournalPath, at: Seq, count: u64, millis: u128) -> Answer {
    let last = at.0 + count - 1;
    let records = match count {
        1 => format!("1 record written, position {last}"),
        _ => format!("{count} records written, positions {} to {last}", at.0),
    };
    Answer {
        text: format!("Journal {path}: {records} ({millis} ms)\n"),
        json: json!({
            "journal": path.to_string(),
            "records": count,
            "first_position": at.0,
            "last_position": last,
            "millis": millis,
        }),
    }
}

/// What `read` prints for a person: the position before each record.
#[must_use]
pub fn numbered(from: Seq, records: &[Value]) -> String {
    let lines = (from.0..).zip(records);
    let lines = lines.map(|(at, record)| format!("{at:<8}  {}\n", escaped(record.as_bytes())));
    lines.collect()
}

/// What `read --json` prints: one object on each line. A record that is no
/// UTF-8 is there as its bytes in hex.
#[must_use]
pub fn objects(from: Seq, records: &[Value]) -> String {
    let object = |(at, record): (u64, &Value)| {
        let bytes = record.as_bytes();
        let object = if let Ok(text) = std::str::from_utf8(bytes) {
            json!({"position": at, "record": text})
        } else {
            let mut hex = String::new();
            for byte in bytes {
                write!(hex, "{byte:02x}").expect("a String takes every text");
            }
            json!({"position": at, "record_hex": hex})
        };
        format!("{object}\n")
    };
    (from.0..).zip(records).map(object).collect()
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

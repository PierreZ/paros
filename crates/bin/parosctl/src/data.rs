//! What `write` and `read` do to a journal, and the text that they print.

use std::fmt::Write as _;
use std::pin::pin;

use futures::future::{Either, select};
use moonpool_rpc::RpcProviders;
use paros_client::{Client, Journal, JournalError, Seq, Value};

use crate::{CommandError, JournalPath};

/// Takes the place of the writer of `path`, and writes `records` in one
/// write.
pub(crate) async fn write<P: RpcProviders>(
    client: &Client<P>,
    path: &JournalPath,
    records: &[String],
) -> Result<String, CommandError> {
    let values = records.iter().map(|record| Value::from(record.as_bytes()));
    let values: Vec<Value> = values.collect();
    let count = values.len() as u64;
    let at = on_journal(client, path, async |journal| {
        journal.take_over().await?;
        journal.write(values).await.map_err(|error| match error {
            JournalError::NoAnswer | JournalError::Open(_) | JournalError::Trimmed(_) => {
                CommandError::MaybeWritten
            }
            error => error.into(),
        })
    });
    Ok(committed(at.await?, count))
}

/// Reads the records of `path` from `from`, or from the first one, to the
/// end that the journal has when the command starts.
pub(crate) async fn read<P: RpcProviders>(
    client: &Client<P>,
    path: &JournalPath,
    from: Option<u64>,
) -> Result<String, CommandError> {
    on_journal(client, path, async |journal| {
        let view = journal.view().await?;
        let start = from.map_or(view.first_seq, Seq);
        if start < view.first_seq {
            return Err(JournalError::Trimmed(view.first_seq).into());
        }
        let records = journal.read(start, view.next_seq).await?;
        Ok(match from {
            _ if !records.is_empty() => lines(&records),
            Some(from) if view.first_seq < view.next_seq => {
                format!("The journal `{path}' has no records from position {from}\n")
            }
            _ => format!("The journal `{path}' has no records\n"),
        })
    })
    .await
}

/// Opens the journal of `path`, and runs `work` on it.
async fn on_journal<P: RpcProviders, T>(
    client: &Client<P>,
    path: &JournalPath,
    work: impl AsyncFnOnce(&mut Journal<'_, P>) -> Result<T, CommandError>,
) -> Result<T, CommandError> {
    let tenant = client.tenant(path.tenant.clone());
    let (mut journal, receiving) = tenant.journal(&path.journal).await?;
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

/// `record` as text, in the way of `fdbcli`: a byte that is no printable
/// ASCII is `\xNN`, and a backslash is `\\`.
#[must_use]
pub fn escaped(record: &[u8]) -> String {
    let mut text = String::with_capacity(record.len());
    for byte in record {
        match byte {
            b'\\' => text.push_str("\\\\"),
            b' '..=b'~' => text.push(char::from(*byte)),
            _ => write!(text, "\\x{byte:02x}").expect("a String takes every text"),
        }
    }
    text
}

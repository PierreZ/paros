//! The addresses of the tasks of a journal on moonpool-rpc.
//!
//! An address is `ip:port/task`: the socket of the moonpool-rpc runtime that
//! carries the task, then the name of the task on that runtime. One runtime
//! can carry many tasks, so the name picks the mailbox. The program chooses
//! both parts and writes them in the configuration of the journal.

use std::io;
use std::net::SocketAddr;

use paros_journal::config::Address;

/// The address of the task named `task` on the runtime at `socket`.
///
/// # Panics
///
/// When `task` is empty or holds a `/`: a programmer error.
#[must_use]
pub fn address(socket: SocketAddr, task: &str) -> Address {
    assert!(!task.is_empty(), "a task has a name");
    assert!(!task.contains('/'), "a task name holds no '/'");
    Address(format!("{socket}/{task}"))
}

/// The socket of `address`, `ip:port`: the name of the process that serves
/// it, as moonpool-sim knows it (`shard!` of paros-journal). An address that
/// does not parse names itself.
#[must_use]
pub fn host(address: &Address) -> String {
    parse(address).map_or_else(|_| address.0.clone(), |(socket, _)| socket.to_string())
}

/// The socket and the task name of `address`.
///
/// # Errors
///
/// `address` is not `ip:port/task` with a task name:
/// [`io::ErrorKind::InvalidInput`].
pub fn parse(address: &Address) -> io::Result<(SocketAddr, &str)> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{address} is not an address ip:port/task"),
        )
    };
    let (socket, task) = address.0.split_once('/').ok_or_else(invalid)?;
    if task.is_empty() || task.contains('/') {
        return Err(invalid());
    }
    let socket = socket.parse().map_err(|_| invalid())?;
    Ok((socket, task))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_parses_back() {
        let socket: SocketAddr = "10.0.1.2:4500".parse().unwrap();
        let address = address(socket, "node-3");
        assert_eq!(address.0, "10.0.1.2:4500/node-3");
        assert_eq!(parse(&address).unwrap(), (socket, "node-3"));
        assert_eq!(host(&address), "10.0.1.2:4500");
    }

    #[test]
    fn a_bad_address_is_refused() {
        for bad in [
            "10.0.1.2:4500",
            "10.0.1.2:4500/",
            "10.0.1.2/node",
            "x:1/node",
            "1.2.3.4:5/a/b",
        ] {
            let error = parse(&Address(bad.to_owned())).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{bad}");
        }
    }
}

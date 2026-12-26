//! How a program reaches a cell: a network runtime that listens, and a
//! [`Client`] on it.
//!
//! It takes the providers from its caller, so it runs on real sockets, in a
//! simulation and in a browser.

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};

use moonpool_rpc::{RpcConfig, RpcDriver, RpcProviders};
use paros_control::cell::WriteLimits;
use paros_journal_moonpool::JournalRpc;

use crate::calls::Patience;
use crate::client::{Client, rpc_config};

/// The address of a program that names none: a free port of this host.
pub const LOCAL: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

/// Listens at `listen`, and gives a client of the cell of `machines`. The program
/// runs [`RpcDriver::run`] beside the calls of the client.
///
/// A client listens, because a journal sends each answer as a packet to the
/// address of its client. So `listen` is an address that the machines can call,
/// and never the one of every network (`0.0.0.0`).
///
/// # Errors
///
/// The runtime cannot listen there.
pub async fn connect<P: RpcProviders>(
    providers: P,
    listen: SocketAddr,
    machines: Vec<SocketAddr>,
    patience: Patience,
) -> io::Result<(Client<P>, RpcDriver<P>)> {
    let config = rpc_config(WriteLimits::DEFAULT, RpcConfig::default());
    let at = listen.to_string();
    let (driver, rpc) = RpcDriver::listen(providers.clone(), &at, config.clone()).await?;
    let me = rpc.address().unwrap_or(listen);
    let journals = JournalRpc::register(&rpc, &config).map_err(io::Error::other)?;
    let client = Client::new(providers, rpc, journals, me, machines, patience);
    Ok((client, driver))
}

/// The address of this host on the network of `machine`, with a free port, for
/// a program on real sockets. It sends nothing: the system only chooses the way
/// to `machine`.
#[must_use]
pub fn this_host(machine: SocketAddr) -> Option<SocketAddr> {
    let any = match machine {
        SocketAddr::V4(_) => SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)),
        SocketAddr::V6(_) => SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0)),
    };
    let socket = UdpSocket::bind(any).ok()?;
    socket.connect(machine).ok()?;
    let mut here = socket.local_addr().ok()?;
    here.set_port(0);
    Some(here)
}

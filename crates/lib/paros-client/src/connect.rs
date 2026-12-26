//! How a program reaches a cell: a network runtime that listens, with a
//! [`Client`] and a [`Universe`] on it.
//!
//! It takes the providers from its caller, so it runs on real sockets, in a
//! simulation and in a browser.

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};

use moonpool_rpc::{RpcConfig, RpcDriver, RpcHandle, RpcProviders};
use paros_control::cell::WriteLimits;
use paros_journal_moonpool::JournalRpc;

use crate::calls::Patience;
use crate::client::{Client, rpc_config};
use crate::universe::Universe;

/// The address of a program that names none: a free port of this host.
pub const LOCAL: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

/// What [`connect`] gives: the clients of a program and their network runtime.
pub struct Connected<P: RpcProviders> {
    /// The client of the cell of the machines.
    pub client: Client<P>,
    /// The client of every cell of the universe of the machines.
    pub universe: Universe<P>,
    /// The runtime, for calls of its own.
    pub rpc: RpcHandle<P>,
    /// The program runs [`RpcDriver::run`] beside its calls.
    pub driver: RpcDriver<P>,
}

/// Listens at `listen`, and gives the clients that reach `machines`.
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
) -> io::Result<Connected<P>> {
    let config = rpc_config(WriteLimits::DEFAULT, RpcConfig::default());
    let at = listen.to_string();
    let (driver, rpc) = RpcDriver::listen(providers.clone(), &at, config.clone()).await?;
    let me = rpc.address().unwrap_or(listen);
    let journals = JournalRpc::register(&rpc, &config).map_err(io::Error::other)?;
    let universe = Universe::new(
        providers.clone(),
        rpc.clone(),
        journals.clone(),
        me,
        machines.clone(),
        patience,
    );
    let client = Client::new(providers, rpc.clone(), journals, me, machines, patience);
    Ok(Connected {
        client,
        universe,
        rpc,
        driver,
    })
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

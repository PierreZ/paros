//! The network of `paros_journal::ports`, in memory: a queue of packets for
//! each address, in order, with no loss but a machine that is down.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::io;
use std::rc::Rc;
use std::task::{Poll, Waker};

use paros_journal::config::Address;
use paros_journal::ports::Network;
use paros_journal::wire::Packet;

/// A queue of packets for each address, and the waker of its receiver.
#[derive(Default)]
pub struct Mailboxes {
    queues: BTreeMap<Address, VecDeque<Packet>>,
    wakers: BTreeMap<Address, Waker>,
    /// The addresses whose machine is down: nothing reaches them, and
    /// nothing leaves them.
    pub down: BTreeSet<Address>,
    /// How many packets went through the network.
    pub sent: usize,
    /// How many packets each address sent.
    pub sent_by: BTreeMap<Address, usize>,
}

/// The network of one address: it delivers every packet, in order.
#[derive(Clone)]
pub struct Wire {
    pub me: Address,
    pub mailboxes: Rc<RefCell<Mailboxes>>,
}

impl Network for Wire {
    fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
        let mut mailboxes = self.mailboxes.borrow_mut();
        if mailboxes.down.contains(&self.me) || mailboxes.down.contains(to) {
            return std::future::ready(Ok(()));
        }
        mailboxes.sent += 1;
        *mailboxes.sent_by.entry(self.me.clone()).or_default() += 1;
        mailboxes
            .queues
            .entry(to.clone())
            .or_default()
            .push_back(packet);
        if let Some(waker) = mailboxes.wakers.remove(to) {
            waker.wake();
        }
        std::future::ready(Ok(()))
    }

    async fn receive(&self) -> io::Result<Packet> {
        std::future::poll_fn(|cx| {
            let mut mailboxes = self.mailboxes.borrow_mut();
            if mailboxes.down.contains(&self.me) {
                return Poll::Pending;
            }
            let next = mailboxes
                .queues
                .get_mut(&self.me)
                .and_then(VecDeque::pop_front);
            if let Some(packet) = next {
                return Poll::Ready(Ok(packet));
            }
            mailboxes.wakers.insert(self.me.clone(), cx.waker().clone());
            Poll::Pending
        })
        .await
    }

    /// Every task of this program runs in one process.
    fn host(&self, address: &Address) -> String {
        address.0.clone()
    }

    fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
        None
    }

    fn is_dead(&self, _address: &Address) -> bool {
        false
    }
}

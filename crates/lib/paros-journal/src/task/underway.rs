//! What a task tells the handles while the data that it waits for moves
//! ([`Packet::Underway`]).

use std::collections::BTreeMap;
use std::time::Duration;

use paros_consensus::Message;
use paros_consensus::journal::{ClientId, Request, RequestId};

use crate::config::{Address, Tunables};
use crate::ports::Network;
use crate::wire::{Packet, UNDERWAY_IDS};

/// One thing that a handle waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Wanted {
    /// A request of the client table.
    Request(ClientId, RequestId),
    /// A call or a read, by the id of its answer.
    Call(u64),
    /// The answer to a round of `PreRead`s, by the token of the round.
    Round(u64),
    /// The basis of the task.
    Basis,
}

/// The word of one task to the handles: at most twice in each
/// [`Tunables::resend`], so that no handle sends a copy.
#[derive(Debug, Default)]
pub(crate) struct Underway {
    /// When the task last told them.
    told: Option<Duration>,
}

impl Underway {
    /// Whether the word is due at `now`. The task then sends it.
    pub(crate) fn is_due(&mut self, now: Duration, tunables: &Tunables) -> bool {
        let every = tunables.resend / 2;
        let due = self
            .told
            .is_none_or(|told| now.saturating_sub(told) >= every);
        if due {
            self.told = Some(now);
        }
        due
    }
}

/// The handle that waits for `request`, and what it waits for. `None` for a
/// request that names no address.
pub(crate) fn asked(request: &Request) -> Option<(Address, Wanted)> {
    let address = Address::from_client(&request.reply_to)?;
    Some((address, Wanted::Request(request.client, request.id)))
}

/// What the sender of `packet` waits for, when it is a handle or a batcher that
/// waits.
pub(crate) fn wanted(packet: &Packet) -> Vec<(Address, Wanted)> {
    match packet {
        Packet::Read {
            reply_to, message, ..
        } => {
            let wanted = match message {
                Message::PreRead { ctx, .. } => vec![Wanted::Round(*ctx)],
                Message::Read { ctxs, .. } if ctxs.is_empty() => vec![Wanted::Basis],
                Message::Read { ctxs, .. } => ctxs.iter().copied().map(Wanted::Call).collect(),
                _ => Vec::new(),
            };
            let wanted = wanted.into_iter();
            wanted.map(|wanted| (reply_to.clone(), wanted)).collect()
        }
        Packet::Call { reply_to, id, .. } => vec![(reply_to.clone(), Wanted::Call(*id))],
        Packet::Propose { requests, .. } => requests.iter().filter_map(asked).collect(),
        _ => Vec::new(),
    }
}

/// Tells each handle which of its requests and calls, of `held`, are on their
/// way.
pub(crate) async fn tell<N: Network>(
    network: &N,
    held: impl IntoIterator<Item = (Address, Wanted)>,
) {
    let mut handles: BTreeMap<Address, Vec<Wanted>> = BTreeMap::new();
    for (address, held) in held {
        handles.entry(address).or_default().push(held);
    }
    for (address, held) in handles {
        probe!(
            reachable,
            "paros-journal: a client hears that its call is on its way"
        );
        for part in held.chunks(UNDERWAY_IDS) {
            let mut requests = Vec::new();
            let mut calls = Vec::new();
            let mut rounds = Vec::new();
            let mut basis = false;
            for held in part {
                match held {
                    Wanted::Request(client, id) => requests.push((*client, *id)),
                    Wanted::Call(id) => calls.push(*id),
                    Wanted::Round(token) => rounds.push(*token),
                    Wanted::Basis => basis = true,
                }
            }
            let packet = Packet::Underway {
                requests,
                calls,
                rounds,
                basis,
            };
            let _ = network.send(&address, packet).await;
        }
    }
}

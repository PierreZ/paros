//! What travels on the wire of the flow, and what the network does with it.

use paros_consensus::Message;
use paros_consensus::batcher::Batch;
use paros_consensus::contract::ResultBatch;
use paros_consensus::contract::reply::Reply;
use paros_consensus::journal::Request;
use paros_consensus::matchmaker::{FromMatchmaker, ToMatchmaker};

use super::Who;

/// One message in flight.
#[derive(Clone, Debug)]
pub(super) struct Packet {
    pub id: u64,
    pub from: Who,
    pub to: Who,
    pub carried: Carried,
}

/// What a packet carries. `Peer` is the protocol of the core; the
/// matchmaker service is its own contract; the last four are the driver's
/// own wire, as in `parosd`.
#[derive(Clone, Debug)]
pub(super) enum Carried {
    Peer(Message),
    ToMatchmaker(ToMatchmaker),
    FromMatchmaker(FromMatchmaker),
    /// A client's write to a batcher.
    Request(Box<Request>),
    /// A batcher's batch to the leader.
    Batch(Batch),
    /// A replica's results of one slot to an unbatcher.
    Results(ResultBatch),
    /// An unbatcher's answer to the client.
    Reply(Reply),
}

impl Carried {
    /// The name of the message, as the page shows it.
    pub fn kind(&self) -> String {
        match self {
            Carried::Peer(message) => message.kind().to_string(),
            Carried::ToMatchmaker(ToMatchmaker::Match(request)) => {
                let purpose = format!("{:?}", request.purpose);
                let purpose = purpose
                    .split([' ', '{', '('])
                    .next()
                    .unwrap_or_default()
                    .to_string();
                format!("Match {purpose}")
            }
            Carried::ToMatchmaker(ToMatchmaker::Gc(_)) => "Gc".to_string(),
            Carried::ToMatchmaker(ToMatchmaker::Reconfigure(_)) => "Reconfigure".to_string(),
            Carried::FromMatchmaker(FromMatchmaker::Match(_)) => "MatchReply".to_string(),
            Carried::FromMatchmaker(FromMatchmaker::Gc(_)) => "GcAck".to_string(),
            Carried::FromMatchmaker(FromMatchmaker::Reconfigure(_)) => {
                "ReconfigureReply".to_string()
            }
            Carried::Request(_) => "Write".to_string(),
            Carried::Batch(_) => "Batch".to_string(),
            Carried::Results(_) => "Results".to_string(),
            Carried::Reply(_) => "Reply".to_string(),
        }
    }
}

/// What the network does with one packet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Fate {
    Deliver,
    Lose,
}

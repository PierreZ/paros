//! The parties of the flow: who sends and who gets each message, and the
//! names that the page shows for them.

use paros_consensus::NodeId;

use super::{MATCHMAKERS, MEMBERS, REPLICA_BASE, Refused, SPARE, THREE};

/// One party of the page.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Who {
    /// The client of the journal.
    Client,
    /// A batcher, by its rank.
    Batcher(u64),
    /// An acceptor of the pool, by its node id. The leader is one of them.
    Node(u64),
    /// A matchmaker.
    Matchmaker(u64),
    /// A proxy leader.
    Proxy(u64),
    /// A replica, by its rank.
    Replica(u64),
    /// An unbatcher.
    Unbatcher(u64),
    /// The client reader beside a replica, by the replica's node id.
    Reader(u64),
}

impl Who {
    /// The party behind a node id on the wire: an acceptor, or a replica.
    #[must_use]
    pub fn of(id: NodeId) -> Self {
        if id.0 >= REPLICA_BASE {
            Who::Replica(id.0 - REPLICA_BASE)
        } else {
            Who::Node(id.0)
        }
    }

    /// The party that a lane id names (`n1`, `p0`, `m2`, `r1`, `b0`, `u2`).
    ///
    /// # Errors
    ///
    /// When the id names no party of the journal.
    pub fn parse(text: &str) -> Result<Self, Refused> {
        let refused = || Refused(format!("no role is called {text}"));
        let (kind, number) = text.split_at(text.len().min(1));
        let n: u64 = number.parse().map_err(|_| refused())?;
        let who = match kind {
            "n" if MEMBERS.contains(&n) || n == SPARE => Who::Node(n),
            "m" if n < MATCHMAKERS => Who::Matchmaker(n),
            "p" if n < THREE => Who::Proxy(n),
            "r" if n < THREE => Who::Replica(n),
            "b" if n < THREE => Who::Batcher(n),
            "u" if n < THREE => Who::Unbatcher(n),
            _ => return Err(refused()),
        };
        Ok(who)
    }
}

/// The id of a party's lane. A reader shares the lane of its replica.
#[must_use]
pub fn lane(who: Who) -> String {
    match who {
        Who::Client => "client".to_string(),
        Who::Batcher(b) => format!("b{b}"),
        Who::Node(id) => format!("n{id}"),
        Who::Matchmaker(m) => format!("m{m}"),
        Who::Proxy(p) => format!("p{p}"),
        Who::Replica(r) => format!("r{r}"),
        Who::Unbatcher(u) => format!("u{u}"),
        Who::Reader(at) => format!("r{}", at - REPLICA_BASE),
    }
}

/// How a sentence names a party.
#[must_use]
pub fn name(who: Who) -> String {
    match who {
        Who::Client => "the client".to_string(),
        Who::Batcher(b) => format!("batcher {b}"),
        Who::Node(id) => format!("acceptor {id}"),
        Who::Matchmaker(m) => format!("matchmaker {m}"),
        Who::Proxy(p) => format!("proxy leader {p}"),
        Who::Replica(r) => format!("replica {r}"),
        Who::Unbatcher(u) => format!("unbatcher {u}"),
        Who::Reader(at) => format!("the reader beside replica {}", at - REPLICA_BASE),
    }
}

/// Every party that has a lane, in the order of the path of a write.
#[must_use]
pub fn lanes() -> Vec<Who> {
    let mut all = vec![Who::Client];
    all.extend((0..THREE).map(Who::Batcher));
    all.extend((0..MATCHMAKERS).map(Who::Matchmaker));
    all.extend(MEMBERS.iter().copied().chain([SPARE]).map(Who::Node));
    all.extend((0..THREE).map(Who::Proxy));
    all.extend((0..THREE).map(Who::Replica));
    all.extend((0..THREE).map(Who::Unbatcher));
    all
}

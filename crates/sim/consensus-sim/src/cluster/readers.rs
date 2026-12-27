//! The readers of a cluster walk: one client reader
//! (`paros_consensus::reader::Reader`, Compartmentalized Paxos §3.4) beside
//! each node and each replica, at its address. A read asks the reader of a
//! live host: the reader learns the host's read basis, asks one row of the
//! basis's configuration for its watermarks, and sends the `Read` to a
//! replica (most often the host itself, else any node or replica, so that
//! a replica on a newer basis refuses it). The node or the replica that
//! holds the read serves it once it executed the index.
//!
//! A reader is a client process: a crash of its host does not end it. The
//! answers to its address reach it whether the host is up or not. The
//! reader beside host `h` is named `ReaderId(h)`, and the deployment map
//! routes its answers to the host's address ([`host_of`]).

use moonpool_walk::{Cx, sometimes};
use paros_consensus::contract::limits::READ_TTL_TICKS;
use paros_consensus::membership::{QuorumSystem, ReaderId};
use paros_consensus::quorum_read::{ReadBasis, ReadOpen, ReadState};
use paros_consensus::reader::Reader;
use paros_consensus::{Ballot, Message, NodeId, Slot};

use super::{Action, Cluster, ClusterEvent, Envelope, Mutant, Party, Steer, Wire, reach};

/// The liveness judge of the reads: once the faults stop, the reader of each
/// host that runs gets the answer of a linearizable read.
pub const READ_ANSWERED: &str = "a read is answered once the faults stop";

/// The read of the settle rounds that a host's reader waits on.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct SettleRead {
    /// The token of the last read asked.
    ctx: Option<u64>,
    /// The ticks since it was asked.
    waited: u64,
    /// The ticks since the last answer.
    silent: u64,
}

impl SettleRead {
    /// The ticks since the last answer.
    pub(super) fn silent(&self) -> u64 {
        self.silent
    }
}

/// The name of the reader beside the host `host`.
fn reader_at(host: NodeId) -> ReaderId {
    ReaderId(host.0)
}

/// The host the reader `reader` sits beside.
pub(super) fn host_of(reader: ReaderId) -> NodeId {
    NodeId(reader.0)
}

/// A round a reader opened: its number, its reads, and its basis.
type Opened = (u64, Vec<u64>, (Ballot, Option<Slot>));

impl Cluster {
    /// A linearizable read, or (one in four) a sequential read at the
    /// highest index a read answered so far, at the reader of a live host.
    pub(super) fn read(&mut self, cx: &mut Cx<'_, Self>) {
        let mut hosts = self.live_hosts();
        if self.flavor.steer == Steer::LaggingReader {
            let lagging: Vec<NodeId> = hosts.iter().copied().filter(|id| self.lags(*id)).collect();
            // Of those, a node that promised above its belief: the reader
            // of #1228.
            let promised: Vec<NodeId> = lagging
                .iter()
                .copied()
                .filter(|id| {
                    self.node(*id)
                        .live
                        .as_ref()
                        .is_some_and(|n| n.acceptor().promised() > n.acceptors_since())
                })
                .collect();
            let lagging = if promised.is_empty() {
                lagging
            } else {
                promised
            };
            if !lagging.is_empty() {
                hosts = lagging;
            }
        }
        let Some(&host) = cx.rng().pick(&hosts) else {
            return;
        };
        let basis = self.host_basis(host);
        let target = self.read_target(host, basis.as_ref(), cx);
        let ctx = self.next_ctx;
        self.next_ctx += 1;
        if self.flavor.mutant == Some(Mutant::LocalRead) {
            cx.record(ClusterEvent::Planted);
            self.read_locally(host, ctx, basis.as_ref(), cx);
            return;
        }
        if cx.rng().chance(1, 4) {
            let seen = self.reads.seen();
            let asked = if self.flavor.mutant == Some(Mutant::SequentialNoIndex) {
                None
            } else {
                seen
            };
            self.reader(host).read_at_least(ctx, target, asked);
            self.reads.started_at_least(ctx, seen);
            self.pump_reader(host, cx);
        } else {
            self.linearizable_read(host, target, ctx, cx);
        }
    }

    /// The nodes and the replicas that run.
    pub(super) fn live_hosts(&self) -> Vec<NodeId> {
        let nodes = self.pool.iter().copied();
        let nodes = nodes.filter(|id| self.node(*id).live.is_some());
        let replicas = self.replica_ids().into_iter();
        let replicas = replicas.filter(|id| self.replica(*id).live.is_some());
        nodes.chain(replicas).collect()
    }

    /// The reader beside the live host `host`, on the host's read basis.
    fn reader(&mut self, host: NodeId) -> &mut Reader {
        let basis = self.host_basis(host);
        let flush_reads = self.flush_reads;
        // On half of the walks the call of a client lasts three windows, so a
        // round takes answers that come late.
        let windows = if flush_reads.is_multiple_of(2) { 3 } else { 1 };
        let reader = self.readers.entry(host).or_insert_with(|| {
            Reader::new(reader_at(host), flush_reads).with_window(windows * READ_TTL_TICKS)
        });
        if let Some(basis) = basis {
            reader.learn_basis(basis);
        }
        reader
    }

    /// A linearizable read with the fresh token `ctx` at the reader of the
    /// live host `host`, served by `target`.
    pub(super) fn linearizable_read(
        &mut self,
        host: NodeId,
        target: NodeId,
        ctx: u64,
        cx: &mut Cx<'_, Self>,
    ) {
        // The reader keeps its own basis when it is newer than the host's:
        // judge the row on the basis the read opens on.
        let opens_on = self.reader(host).basis().cloned();
        let row = self.unwarned_row(opens_on.as_ref());
        let later = self
            .pool
            .iter()
            .filter_map(|id| self.node(*id).live.as_ref())
            .map(|n| n.acceptor().promised())
            .max();
        sometimes!(
            row.is_some() && later > opens_on.as_ref().map(|b| b.since),
            reach::UNWARNED_ROW
        );
        assert_ne!(
            self.reader(host).read(ctx, target, row),
            ReadOpen::TokenInUse,
            "the walk draws a fresh token for each read"
        );
        self.reads.started(ctx);
        self.pump_reader(host, cx);
    }

    /// [`Steer::LaggingReader`] on a grid: a row of the basis's
    /// configuration of which every member is live and promised no ballot
    /// above the basis, the first such row (a member that is down may hold
    /// a later promise on its disk). A read on that row learns of no later
    /// leadership from its answers: only the seal of every row of a prior
    /// configuration (`AcceptorConfig::has_phase1_seal`) keeps it from
    /// missing what that leadership chose. `None` on another walk, or when
    /// every row holds such a member.
    fn unwarned_row(&self, basis: Option<&ReadBasis<NodeId>>) -> Option<usize> {
        let basis = basis?;
        let QuorumSystem::Grid { rows, .. } = basis.config().quorum_system() else {
            return None;
        };
        if self.flavor.steer != Steer::LaggingReader {
            return None;
        }
        (0..rows).find(|row| {
            basis
                .config()
                .phase1_addressees(Some(*row))
                .iter()
                .all(|member| {
                    self.node(*member)
                        .live
                        .as_ref()
                        .is_some_and(|n| n.acceptor().promised() <= basis.since)
                })
        })
    }

    /// The host that serves a read of the reader at `host`: the host
    /// itself, or, for a quarter of the reads, any node or replica. A
    /// lagging-reader walk sends half of these to a host on a newer basis
    /// than `basis`, which refuses a read on the older one and teaches the
    /// reader its basis.
    fn read_target(
        &self,
        host: NodeId,
        basis: Option<&ReadBasis<NodeId>>,
        cx: &mut Cx<'_, Self>,
    ) -> NodeId {
        if !cx.rng().chance(1, 4) {
            return host;
        }
        let mut targets: Vec<NodeId> = self.pool.clone();
        targets.extend(self.replica_ids());
        let since = basis.map(|b| b.since);
        let newer: Vec<NodeId> =
            if self.flavor.steer == Steer::LaggingReader && cx.rng().chance(1, 2) {
                targets
                    .iter()
                    .copied()
                    .filter(|t| self.host_basis(*t).map(|b| b.since) > since)
                    .collect()
            } else {
                Vec::new()
            };
        let from = if newer.is_empty() { &targets } else { &newer };
        *cx.rng().pick(from).expect("a cluster has nodes")
    }

    /// The read basis of the live host `host`, a node or a replica.
    fn host_basis(&self, host: NodeId) -> Option<ReadBasis<NodeId>> {
        if self.replica_ids().contains(&host) {
            self.replica(host).live.as_ref()?.read_basis()
        } else {
            self.node(host).live.as_ref()?.read_basis()
        }
    }

    /// The [`Mutant::LocalRead`] bug: the host serves the read from its own
    /// prefix, with no round of `PreRead`s.
    fn read_locally(
        &mut self,
        host: NodeId,
        ctx: u64,
        basis: Option<&ReadBasis<NodeId>>,
        cx: &mut Cx<'_, Self>,
    ) {
        let (who, index) = if self.replica_ids().contains(&host) {
            let replica = self.replica(host).live.as_ref().expect("a live host");
            (
                format!("replica {}", host.0),
                replica.replica().chosen_index(),
            )
        } else {
            let node = self.node(host).live.as_ref().expect("a live host");
            (format!("node {}", host.0), node.replica().chosen_index())
        };
        self.reads.started(ctx);
        if let Some(basis) = basis {
            for event in self
                .tracer
                .read_local(host, (basis.since, basis.fence), index)
            {
                cx.record(event);
            }
        }
        self.reads.answered(&who, ctx, index);
    }

    /// Step the reader at `host` with an answer to its address: a
    /// `PreReadAck` or a `ReadRefused`. A host whose reader never read
    /// drops it.
    pub(super) fn reader_step(&mut self, host: NodeId, msg: Message, cx: &mut Cx<'_, Self>) {
        if !self.readers.contains_key(&host) {
            return;
        }
        if self.flavor.mutant == Some(Mutant::LosePreReadAcks)
            && matches!(msg, Message::PreReadAck { .. })
        {
            cx.record(ClusterEvent::Planted);
            return;
        }
        if self.stopped_by_a_refusal(host, &msg) || self.hides_the_returned(&msg) {
            cx.record(ClusterEvent::Planted);
            return;
        }
        if let Some(event) = self.read_fold(host, &msg) {
            if let ClusterEvent::ReadFold {
                acceptor,
                refused: true,
                ..
            } = &event
                && self.cut_off_node() == Some(*acceptor)
            {
                self.refused_in_the_cut.insert(host);
            }
            cx.record(event);
        }
        let of_the_returned = self.round_of_the_returned(host, &msg);
        let reader = self.readers.get_mut(&host).expect("checked above");
        let superseded = reader.counters().superseded;
        let refused = reader.counters().refused;
        reader.step(msg);
        let ended = reader.counters().superseded > superseded;
        sometimes!(
            reader.counters().superseded > superseded,
            reach::READ_SUPERSEDED
        );
        sometimes!(reader.counters().refused > refused, reach::READ_REFUSED);
        if let (Some(round), false) = (of_the_returned, ended) {
            self.served_by_the_returned(host, round);
        }
        self.pump_reader(host, cx);
    }

    /// The [`Mutant::RefusalStopsReads`] bug: whether the driver drops the
    /// answer `msg`, since an answer above the basis of the reader at `host`
    /// reached it.
    fn stopped_by_a_refusal(&mut self, host: NodeId, msg: &Message) -> bool {
        let Message::PreReadAck { config_since, .. } = msg else {
            return false;
        };
        if self.flavor.mutant != Some(Mutant::RefusalStopsReads) {
            return false;
        }
        let Some(basis) = self.readers[&host].basis().map(|basis| basis.since) else {
            return false;
        };
        if config_since.is_some_and(|fence| fence > basis) {
            self.stopped_readers.insert(host, basis);
        }
        self.stopped_readers.get(&host) == Some(&basis)
    }

    /// The fold of an answer that the reader at `host` is about to step: a
    /// `PreReadAck` from a member of the row of a round it holds open, the
    /// first from that member, or the first of it whose fence is above the
    /// basis (`QuorumReads::fold` ignores the others).
    fn read_fold(&self, host: NodeId, msg: &Message) -> Option<ClusterEvent> {
        let Message::PreReadAck {
            from,
            ctx,
            watermark,
            config_since,
        } = msg
        else {
            return None;
        };
        let reader = self.readers.get(&host)?;
        let round = reader.rounds().pending().iter().find(|r| r.ctx() == *ctx)?;
        let (token, _) = self.tracer.read_round(host, *ctx)?;
        let refused = config_since.is_some_and(|fence| fence > round.since());
        let counts =
            !round.refused().contains(from) && (refused || !round.watermarks().contains_key(from));
        let folds = round.config().is_phase1_addressee(*from, round.row()) && counts;
        folds.then_some(ClusterEvent::ReadFold {
            acceptor: *from,
            ctx: token,
            watermark: *watermark,
            fence: *config_since,
            refused,
        })
    }

    /// The client of the settle rounds, on a walk that reads: the reader of
    /// each live host asks a linearizable read, and asks again when its
    /// read window passed with no answer, until one is answered
    /// ([`READ_ANSWERED`]). While a node is cut off, the other readers ask on
    /// after each answer, and `Cluster::tick_cut_off` judges them. While a node is
    /// silent, `Cluster::tick_silence` asks the reads; once it is back, every
    /// reader asks on until its row served.
    pub(super) fn settle_reads(&mut self, cx: &mut Cx<'_, Self>) {
        let cut_off = self.cut_off_node();
        let silence = self.flavor.steer == Steer::SilentNode && cut_off.is_some();
        if !self.flavor.allows(Action::Read) || silence {
            return;
        }
        for host in self.live_hosts() {
            if cut_off == Some(host) {
                continue;
            }
            let mut asked = self.settle_reads.get(&host).copied().unwrap_or_default();
            if asked.ctx.is_some() {
                asked.waited += 1;
                asked.silent += 1;
            }
            let answered = asked.ctx.is_some_and(|ctx| self.reads.is_answered(ctx));
            if answered {
                asked.silent = 0;
            }
            let asks = match asked.ctx {
                None => true,
                Some(_) if answered => self.reads_go_on(),
                Some(_) => asked.waited > READ_TTL_TICKS,
            };
            if asks {
                let ctx = self.next_ctx;
                self.next_ctx += 1;
                asked.ctx = Some(ctx);
                asked.waited = 0;
                self.linearizable_read(host, host, ctx, cx);
            }
            self.settle_reads.insert(host, asked);
        }
    }

    /// [`READ_ANSWERED`] at the end of a walk: each host that runs has an
    /// answered read of the settle rounds.
    pub(super) fn reads_answered(&self) -> Result<(), String> {
        if !self.flavor.allows(Action::Read) {
            return Ok(());
        }
        for host in self.live_hosts() {
            let asked = self.settle_reads.get(&host).and_then(|read| read.ctx);
            if !asked.is_some_and(|ctx| self.reads.is_answered(ctx)) {
                return Err(format!(
                    "{READ_ANSWERED}: the reader of {} waits on read {asked:?}",
                    host.0
                ));
            }
        }
        Ok(())
    }

    /// Tick every reader.
    pub(super) fn tick_readers(&mut self, cx: &mut Cx<'_, Self>) {
        let hosts: Vec<NodeId> = self.readers.keys().copied().collect();
        for host in hosts {
            self.readers.get_mut(&host).expect("a reader").tick();
            self.pump_reader(host, cx);
            self.answer_no_round(host, cx);
        }
    }

    /// Record the rounds the reader at `host` opened, and send what it
    /// released.
    fn pump_reader(&mut self, host: NodeId, cx: &mut Cx<'_, Self>) {
        let Some(reader) = self.readers.get_mut(&host) else {
            return;
        };
        let messages = reader.take_messages();
        let opened: Vec<Opened> = reader
            .rounds()
            .pending()
            .iter()
            .filter(|r| self.tracer.read_round(host, r.ctx()).is_none())
            .map(|r| {
                let ctxs = reader
                    .round_reads(r.ctx())
                    .expect("an open round has reads")
                    .to_vec();
                (r.ctx(), ctxs, (r.since(), r.fence()))
            })
            .collect();
        for (round, ctxs, basis) in opened {
            let event = self.tracer.read_start(host, round, &ctxs, basis);
            cx.record(event);
        }
        let replicas = self.replica_ids();
        let from_node = !replicas.contains(&host);
        for (to, msg) in messages {
            self.tracer.read_sent(host, &msg);
            let envelope = Envelope {
                to: if replicas.contains(&to) {
                    Party::Replica(to)
                } else {
                    Party::Node(to)
                },
                msg: Wire::Paxos(msg),
            };
            if from_node {
                self.send_from(host, vec![envelope], cx);
            } else {
                cx.send(envelope);
            }
        }
    }

    /// Answer the reads that the node or replica `at` (named `who`) served.
    pub(super) fn serve_reads(
        &mut self,
        who: &str,
        at: NodeId,
        states: &[ReadState],
        cx: &mut Cx<'_, Self>,
    ) {
        for state in states {
            if let Some(event) =
                self.tracer
                    .read_serve(at, host_of(state.reader), state.ctx, state.index)
            {
                cx.record(event);
            }
            self.reads.answered(who, state.ctx, state.index);
            self.answered_past_the_cut(host_of(state.reader));
        }
    }
}

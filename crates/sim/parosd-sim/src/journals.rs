//! The judges of journal-sim on each journal of the cell: the control journal,
//! the journal of the election and each created one, each judged alone.
//!
//! - **votes**: a node forgets a vote or a promise;
//! - **stores**: a store does not read back what it wrote;
//! - **agreement**: two tasks hold two things where the protocol allows one. A
//!   client may never see it, because a read asks one node;
//! - **taken out**: a configuration in force names a node that the cell took out;
//! - **released**: a chosen set names a matchmaker that the cell took out, at the
//!   withdraw or later.
//!
//! The judges of journal-sim that read the calls get them from the machines
//! ([`crate::calls`]): the fence, the views and the writers. The clients of the cell
//! have their own judges beside them: the ledger and the chain.

use std::io;

use journal_sim::event::Registry;
use journal_sim::judge::{
    Judge, Verdict, agreement::Agreement, judge, released::Released, stores::Stores,
    taken_out::TakenOut, votes::Votes,
};
use moonpool_sim::{RandomProvider, SimContext};
use paros_consensus::contract::AcceptorWrite;
use paros_consensus::journal::{Command, JournalId, JournalView, Outcome};
use paros_consensus::{Slot, WriteOp};
use paros_control::cell::Task;
use paros_journal::config::Role;
use paros_journal::ports::{DiskProgress, LearnedStorage, Records, Scrub, Storage};
use paros_journal::wire::{ClientAnswer, Packet};

use crate::planted::Break;
use crate::record::Record;

fn judges() -> Vec<Box<dyn Judge>> {
    vec![
        Box::new(Votes::default()),
        Box::new(Stores::default()),
        Box::new(Agreement::default()),
        Box::new(TakenOut::default()),
        Box::new(Released::default()),
    ]
}

/// Which journal of the cell of `record` has the id `journal`.
fn name(record: &Record, journal: JournalId) -> String {
    let id = journal.0;
    match record.plan() {
        Some(plan) if plan.control().journal == journal => format!("control journal {id:x}"),
        Some(plan) if plan.election().journal == journal => format!("election journal {id:x}"),
        _ => format!("journal {id:x}"),
    }
}

/// Every rule that a journal of the run broke, with the judge that says it.
pub(crate) fn reds(ctx: &SimContext, record: &Record) -> Vec<String> {
    let mut reds = Vec::new();
    for (journal, registry) in Registry::all(ctx.state()) {
        for (judge, verdict) in judge(judges(), &registry.since(0)) {
            if let Verdict::Red { at, why } = verdict {
                let name = name(record, JournalId(journal.0));
                reds.push(format!("{judge}: {name}, event {at}: {why}"));
            }
        }
    }
    let plan = record.plan();
    let own = plan
        .iter()
        .flat_map(|plan| [plan.control(), plan.election()]);
    let own: Vec<JournalId> = own.map(|booking| booking.journal).collect();
    for (journal, calls) in record.all_calls() {
        for (judge, verdict) in calls.judge(!own.contains(&journal)) {
            if let Verdict::Red { at, why } = verdict {
                let name = name(record, journal);
                reds.push(format!("{judge}: {name}, call event {at}: {why}"));
            }
        }
    }
    reds
}

/// The planted break [`Break::ForgetsARecord`]: takes the last record of the
/// journal out of the answer `packet` to a read, and answers whether it did. A
/// read of one record stays: a client reads the last one before it writes.
pub(crate) fn forgets(packet: &mut Packet) -> bool {
    let Packet::Answer {
        answer:
            ClientAnswer::Records {
                from,
                records,
                view,
            },
        ..
    } = packet
    else {
        return false;
    };
    let is_the_end = from.0 + records.len() as u64 == view.next_seq.0;
    if records.len() < 2 || !is_the_end {
        return false;
    }
    records.pop();
    view.next_seq.0 -= 1;
    true
}

/// The planted break [`Break::ForgetsTheClaim`]: a node that does not know that one
/// program claimed the journal. It says that it took a refused write, or refuses it
/// and names no writer. Answers how many results it changed.
pub(crate) fn forgets_the_claim(packet: &mut Packet, random: &impl RandomProvider) -> usize {
    let replies = match packet {
        Packet::Results(results) => &mut results.replies[..],
        Packet::Reply(reply) => std::slice::from_mut(reply),
        _ => return 0,
    };
    let refused = replies.iter_mut().filter_map(|reply| match &reply.outcome {
        Outcome::Refused(view) if view.leader.is_some() => {
            let view = *view;
            Some((&mut reply.outcome, view))
        }
        _ => None,
    });
    let changed = refused.map(|(outcome, view)| {
        *outcome = if random.random_bool(0.5) {
            Outcome::Accepted {
                seq: view.next_seq,
                count: 1,
            }
        } else {
            Outcome::Refused(JournalView {
                leader: None,
                ..view
            })
        };
    });
    changed.count()
}

/// The store of a node. With the planted break ([`Break::StoresAnotherValue`])
/// it holds a no-op in place of each value that the node votes for.
pub struct Voted<S> {
    pub(crate) inner: S,
    pub(crate) task: Task,
    pub(crate) record: Record,
    pub(crate) planted: Option<Break>,
}

impl<S> Voted<S> {
    /// The break is in the first node of the control journal.
    fn is_broken(&self) -> bool {
        self.planted == Some(Break::StoresAnotherValue)
            && self.record.plan().is_some_and(|plan| {
                let control = plan.control();
                let first = control.nodes.members.keys().next();
                control.journal == self.task.journal
                    && first.map(|id| Role::Node(*id)) == Some(self.task.role)
            })
    }
}

impl<S: Storage<Write = WriteOp>> Storage for Voted<S> {
    type Image = S::Image;
    type Write = WriteOp;

    async fn load(&mut self) -> io::Result<S::Image> {
        self.inner.load().await
    }

    async fn persist(&mut self, writes: &[WriteOp]) -> io::Result<()> {
        if !self.is_broken() {
            return self.inner.persist(writes).await;
        }
        let mut writes = writes.to_vec();
        for write in &mut writes {
            if let WriteOp::Acceptor(AcceptorWrite::AppendAccepted { value, .. }) = write
                && *value != Command::Noop
            {
                *value = Command::Noop;
                self.record.count("planted break");
            }
        }
        self.inner.persist(&writes).await
    }

    async fn scrub(&mut self, soon: bool) -> io::Result<Scrub> {
        self.inner.scrub(soon).await
    }
}

impl<S: LearnedStorage> LearnedStorage for Voted<S> {
    fn progress(&self) -> DiskProgress {
        self.inner.progress()
    }

    fn keep_recent(&mut self, bytes: u64) {
        self.inner.keep_recent(bytes);
    }

    async fn recall(&mut self, slots: &[Slot], max_bytes: u64) -> io::Result<Records> {
        self.inner.recall(slots, max_bytes).await
    }
}

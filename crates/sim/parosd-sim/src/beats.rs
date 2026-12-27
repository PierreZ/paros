//! Stands between the candidate of a machine and the registers of the election.
//! It tells [`Reigns`] of each beat that a register took.

use std::time::Duration;

use moonpool_sim::{SimContext, TimeProvider};
use paros_client::election::Registers;
use paros_protocol::{BeatReply, BeatRequest, Status};

use crate::planted::Break;
use crate::record::Record;
use crate::reigns::Reigns;

/// The registers of a machine, behind the harness.
#[derive(Clone)]
pub struct Beats<R> {
    pub(crate) inner: R,
    pub(crate) ctx: SimContext,
    pub(crate) record: Record,
    /// The start of the machine.
    pub(crate) life: u64,
    pub(crate) planted: Option<Break>,
}

impl<R: Registers> Beats<R> {
    /// What a register says of a beat that it did not get, one time for each call.
    async fn forged(&self, request: BeatRequest) -> Option<BeatReply> {
        self.record.count("planted break");
        // The sleep fails only when the process stops, which drops this future.
        let _ = self.ctx.time().sleep(Duration::from_millis(1)).await;
        Some(BeatReply {
            status: Status::Done.into(),
            birth: 1,
            beats: request.beat.into_iter().collect(),
        })
    }
}

impl<R: Registers> Registers for Beats<R> {
    fn count(&self) -> usize {
        self.inner.count()
    }

    async fn beat(&self, register: usize, request: BeatRequest) -> Option<BeatReply> {
        if self.planted == Some(Break::LeadsWithNoBeat) && request.beat.is_some() {
            return self.forged(request).await;
        }
        let sent = self.ctx.time().now();
        let session = request.beat.as_ref().map(|beat| beat.session);
        let reply = self.inner.beat(register, request).await?;
        let took = |session: &u64| reply.beats.iter().any(|beat| beat.session == *session);
        if let Some(session) = session.filter(took) {
            let reigns: Reigns = self.record.reigns();
            reigns.beats(self.life, session, (register, self.inner.count()), sent);
        }
        Some(reply)
    }
}

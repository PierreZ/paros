//! The birth of the universe, and the controller of its directory.
//!
//! The first cell of a universe makes it, in three steps. Each one looks at what
//! the last ones left, so the next controller finishes what a dead one began:
//!
//! 1. A record of the control journal: the cell holds `paros/universe`.
//! 2. A record of the control journal: that namespace has the journal `directory`.
//! 3. The first record of the directory.
//!
//! The reign of the cell does the first two (`Reigning::make_universe`). The
//! [`Keeper`] does the last one. It is the one writer of the directory while the
//! controller has the turn, and it runs beside the reign: a directory that does not
//! answer stops nothing else in the cell. So a lost call never ends the turn. The
//! keeper begins again.

use std::pin::pin;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::future::{self, Either};
use moonpool_buggify::hint;
use moonpool_core::{LocalTimeProvider, RandomProvider};
use moonpool_rpc::RpcProviders;
use paros_consensus::journal::{JournalId, LeaderUuid, Seq};
use paros_control::cell::{
    Answer, Cell, Command, Description, Refusal, Reign, RequestId, Step, View,
};
use paros_control::universe::{self, Directory, Origin};
use paros_replicated_state_machine::journal::Journal;
use paros_replicated_state_machine::{Error, Member, Tunables, WriterMode};

use super::create::{Next, Wrote, draw};
use super::held::{Held, Holding};
use super::{Machinery, Reigning, gone};
use crate::machine::MachineError;
use crate::watch::{CellJournal, Watch};
use crate::{events, journal};

impl<P: RpcProviders, W: Watch, J: Journal> Reigning<'_, P, W, J> {
    /// Writes the next record that the universe misses in the control journal.
    /// `false` when it misses none, or when the controller cannot write it now.
    /// After `true`, the step can be another one.
    pub(super) async fn make_universe(&mut self) -> Result<bool, MachineError> {
        if self.universe_at.is_some_and(|at| self.now() < at) {
            return Ok(false);
        }
        self.universe_at = None;
        if self.owed(&|_| true) == Ok(None) {
            return Ok(false);
        }
        if !self.reads().await? {
            return Ok(true);
        }
        let view = self.checks.view().filter(View::ready);
        let answers = |machine| view.as_ref().is_some_and(|view| view.answers(machine));
        let command = match (self.owed(&answers), &view) {
            (Ok(None), _) => return Ok(false),
            (Ok(Some(create @ Command::Create { .. })), Some(view)) => {
                match self.book(create, view).await? {
                    Next::Write(command) => Some(*command),
                    Next::Answer(_) | Next::NotReady => None,
                }
            }
            (Ok(command), _) => command,
            (Err(_), _) => None,
        };
        let Some(command) = command else {
            // Too few machines answer now.
            self.universe_at = Some(self.now() + self.on.settings.election.poll);
            return Ok(false);
        };
        match self.write(&command).await? {
            Wrote::Record(Err(refusal)) => Err(MachineError::Broken(format!(
                "the cell refuses a step of its universe: {refusal}"
            ))),
            Wrote::Record(Ok(_)) => {
                hint!(
                    "parosd: the cell controller did one step of the universe",
                    0.5
                )
                .await;
                Ok(true)
            }
            Wrote::Nothing | Wrote::Unknown => Ok(true),
        }
    }

    /// The record that the universe misses in the control journal.
    fn owed(
        &self,
        answers: &dyn Fn(paros_control::cell::MachineId) -> bool,
    ) -> Result<Option<Command>, Refusal> {
        let Some(cell) = self.cell() else {
            return Ok(None);
        };
        let random = self.on.providers.random();
        draw(|| {
            let (request, id) = (RequestId(random.random()), JournalId(random.random()));
            match cell.begin_universe(request, id)? {
                Some(begin) => Ok(Some(begin)),
                None => cell.create_directory(request, id, answers),
            }
        })
    }
}

/// The controller of the directory, for one reign of the cell.
#[derive(Default)]
pub(super) struct Keeper {
    found: Mutex<Option<Found>>,
}

/// What the cell says of the directory.
#[derive(Clone)]
struct Found {
    /// The position of the cell that says it.
    position: Seq,
    /// How to reach the directory.
    directory: Description,
    /// What the directory must say of the cell.
    origin: Origin,
}

impl Keeper {
    fn lock(&self) -> MutexGuard<'_, Option<Found>> {
        self.found.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `cell` is the newest state that the reign has.
    pub(super) fn follow(&self, cell: &Cell) {
        let mut found = self.lock();
        let position = cell.position();
        if found.as_ref().is_some_and(|one| one.position == position) {
            return;
        }
        *found = cell
            .directory()
            .zip(Origin::of(cell))
            .map(|(booking, origin)| Found {
                position,
                directory: cell.describe(booking),
                origin,
            });
    }

    /// Keeps the directory, from the time that the cell has one.
    pub(super) async fn run<P: RpcProviders, W: Watch>(
        &self,
        on: &Machinery<'_, P, W>,
        holding: &Holding<P::Time>,
    ) -> MachineError {
        let directory = loop {
            if let Some(found) = &*self.lock() {
                break found.directory.clone();
            }
            if let Err(error) = pause(on).await {
                return error;
            }
        };
        let opened = journal::open(on, CellJournal::Directory, &directory, "directory");
        let (handle, receiver) = match opened {
            Ok(opened) => opened,
            Err(error) => return MachineError::Failed(error),
        };
        let keeps = pin!(self.keep(on, holding, &handle));
        match future::select(keeps, pin!(receiver.run())).await {
            Either::Left((error, _)) => error,
            Either::Right((error, _)) => MachineError::Failed(error),
        }
    }

    async fn keep<P: RpcProviders, W: Watch, J: Journal>(
        &self,
        on: &Machinery<'_, P, W>,
        holding: &Holding<P::Time>,
        journal: &J,
    ) -> MachineError {
        loop {
            let journal = Held { journal, holding };
            let mode = WriterMode::Single;
            let member = Member::new(journal, mode, Directory::new(), Tunables::DEFAULT);
            let now = on.providers.time().timer();
            let keeping = Keeping {
                on,
                holding,
                found: self,
                rules: Reign::new(on.settings.reign, now),
                member,
            };
            if let Err(error) = keeping.run().await {
                return error;
            }
        }
    }
}

async fn pause<P: RpcProviders, W>(on: &Machinery<'_, P, W>) -> Result<(), MachineError> {
    let slept = on.providers.time().sleep(on.settings.election.poll).await;
    slept.map_err(|_| gone())
}

/// The keeper with its own copy of the directory. It follows the rules of a reign
/// ([`Reign`]) for this journal too.
struct Keeping<'a, P: RpcProviders, W: Watch, J> {
    on: &'a Machinery<'a, P, W>,
    holding: &'a Holding<P::Time>,
    found: &'a Keeper,
    rules: Reign,
    member: Member<Held<'a, J, P::Time>, Directory>,
}

impl<P: RpcProviders, W: Watch, J: Journal> Keeping<'_, P, W, J> {
    fn now(&self) -> Duration {
        self.on.providers.time().timer()
    }

    /// Runs until the directory did not answer for a long time.
    async fn run(mut self) -> Result<(), MachineError> {
        loop {
            let drawn = LeaderUuid(self.on.providers.random().random());
            match self.rules.next(self.now(), self.holding.turn(), drawn) {
                Step::Wait => pause(self.on).await?,
                Step::Lead(uuid) => {
                    let led = self.member.lead(uuid).await;
                    self.ended(&led)?;
                }
                Step::Settle => {
                    let settled = self.member.settle().await;
                    self.ended(&settled)?;
                }
                Step::Sync => {
                    let read = self.member.sync().await;
                    self.ended(&read)?;
                }
                // The keeper declares no journal.
                Step::Unbook => self.rules.ended(Answer::Done, self.now()),
                Step::Serve => self.serve().await?,
                Step::Resign => return Ok(()),
            }
        }
    }

    /// Tells the rules how a call of the directory ended.
    fn ended<T>(&mut self, result: &Result<T, Error>) -> Result<Answer, MachineError> {
        let Some(answer) = Answer::of(result) else {
            let error = result.as_ref().err();
            let what = format!("the directory gives a wrong answer: {error:?}");
            return Err(MachineError::Broken(what));
        };
        self.rules.ended(answer, self.now());
        Ok(answer)
    }

    /// Writes the record that the directory misses about its cell, or waits.
    async fn serve(&mut self) -> Result<(), MachineError> {
        let origin = self.found.lock().as_ref().map(|one| one.origin.clone());
        let missing = origin.zip(self.member.state());
        let missing = missing.and_then(|(origin, directory)| directory.follow(&origin));
        let Some(command) = missing else {
            return pause(self.on).await;
        };
        let written = self.member.propose(&command).await;
        hint!(
            "parosd: the controller wrote to the directory and stops",
            0.5
        )
        .await;
        if self.ended(&written)? != Answer::Done {
            return Ok(());
        }
        match (written.map(|applied| applied.outcome), command) {
            (Ok(Ok(())), universe::Command::Begin(origin)) => {
                events::made_universe(origin.universe);
                Ok(())
            }
            (Ok(Ok(())), _) => Ok(()),
            (outcome, _) => Err(MachineError::Broken(format!(
                "the directory refuses what its cell says: {outcome:?}"
            ))),
        }
    }
}

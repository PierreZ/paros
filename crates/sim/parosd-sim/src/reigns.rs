//! What the machines did with the two journals of the cell, and the judge of
//! the controller.
//!
//! The harness keeps every record of the two journals that a read or an
//! answer showed. From them it folds its own state of the cell, and with the
//! truth of election-sim it knows who has the turn. Four rules are judged at
//! the moment that a machine breaks one:
//!
//! - **The turn.** Each step of a controller that is not a wait or a
//!   resignation, and each call of it that changes the control journal, comes
//!   from the machine that has the turn. The rule holds in the time of the
//!   world: a lease that ends too late breaks it. Such a call also leaves
//!   before the lease of the machine runs out. The lease begins at the last call
//!   that the journal of the election answered, or at the last beat that a majority
//!   of the registers in force took: the earlier one.
//! - **The step.** A machine takes the control journal only as its last step
//!   says.
//! - **The fence.** After a writer took the control journal, the journal
//!   takes no more record of the one before.
//! - **One journal.** Two reads never show two records at one position.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use election_sim::event::{Act, Life, Turn};
use election_sim::line::act;
use election_sim::truth::Truth;
use paros_consensus::Value;
use paros_consensus::journal::{JournalId, JournalView, LeaderUuid, Seq};
use paros_consensus::membership::MatchmakerId;
use paros_control::cell::{
    Booking, Cell, Command, Description, MachineId, Move, Plan, RequestId, Step, Task,
};
use paros_journal::config::Role;
use paros_replicated_state_machine::StateMachine;
use paros_replicated_state_machine::record::Record;

use crate::creator::journals;
use crate::seats;
use crate::terms::Tries;

/// A call that takes the control journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Taking {
    /// The start of the machine that calls.
    pub life: Life,
    /// The writer that it brings.
    pub new: LeaderUuid,
    /// The writer that it replaces.
    pub old: Option<LeaderUuid>,
}

/// What the machines did. A clone shares the same record.
#[derive(Clone, Default)]
pub struct Reigns(Arc<Mutex<Inner>>);

#[derive(Default)]
struct Inner {
    lives: Life,
    /// The ip of the machine of each start.
    ips: BTreeMap<Life, String>,
    /// The records of the control journal, by their position.
    control: BTreeMap<u64, Vec<u8>>,
    /// The records of the journal of the election, by their position.
    election: BTreeMap<u64, Vec<u8>>,
    acts: BTreeMap<u64, Act>,
    /// The start of a machine that sent the join of each candidate.
    candidates: BTreeMap<u128, Life>,
    /// The truth after this many records of the election.
    truth: (usize, Truth),
    /// The state of the cell, once the plan is known.
    cell: Option<Cell>,
    /// The requests whose record created something in `cell`.
    made: BTreeSet<RequestId>,
    /// The nodes and the matchmakers that `cell` took out, and that
    /// [`Reigns::taken_out`] did not give yet.
    taken_out: Vec<(JournalId, Role)>,
    /// Each matchmaker whose seat the cell gave to another machine.
    matchmakers_left: BTreeSet<(JournalId, MatchmakerId)>,
    /// The ones of them that [`Reigns::matchmakers_left`] did not give yet.
    matchmakers_new: Vec<(JournalId, MatchmakerId)>,
    /// Why a journal of `cell` was born wrong.
    born_wrong: Option<String>,
    /// The position after the last record of `cell`.
    next: u64,
    /// Each description that `cell` gave of each created journal, with the
    /// position of the record that made it, in the order of the positions.
    described: BTreeMap<JournalId, Vec<(u64, Description)>>,
    /// The last step of each start that ran a controller.
    steps: BTreeMap<Life, Step>,
    /// The machine ids that were lost when each start did its last two
    /// [`Step::Serve`], the older one first.
    lost: BTreeMap<Life, [Option<BTreeSet<MachineId>>; 2]>,
    /// How each of these tries to serve.
    tries: BTreeMap<Life, Tries>,
    /// The starts whose reign waits, after another step.
    waits: BTreeSet<Life>,
    /// The writer that took the journal from each writer, and where.
    taken: BTreeMap<Option<LeaderUuid>, (LeaderUuid, u64)>,
    /// The writers that each writer was sent to replace.
    sent: BTreeMap<LeaderUuid, BTreeSet<Option<LeaderUuid>>>,
    /// Every writer that the control journal named.
    writers: BTreeSet<LeaderUuid>,
    /// The last position that each writer wrote.
    wrote: BTreeMap<LeaderUuid, u64>,
    /// A call that takes the control journal and that is late.
    late: Option<Taking>,
    /// The machine of that call hears nothing from the journal of the election
    /// either.
    cut: bool,
    /// When each start sent its last call that the journal of the election answered.
    asked: BTreeMap<Life, Duration>,
    /// When each start sent its last join.
    joined: BTreeMap<Life, Duration>,
    /// The last session that each start sent a beat of, and when it sent the last beat
    /// that each register took.
    beats: BTreeMap<Life, (u64, Vec<Option<Duration>>)>,
    /// A controller whose read is slow, and until when. Or, with `true`, its reads get no
    /// answer until a short time before.
    stall: Option<(Life, Duration, bool)>,
    /// The controller whose machine stops at its next read.
    struck: Option<Life>,
    /// The writers whose call was late.
    came_late: BTreeSet<LeaderUuid>,
    /// See [`Reigns::strikes`].
    strikes: usize,
    /// The requests that a start of a machine wrote, and that got no answer.
    open: BTreeMap<RequestId, Life>,
    /// The writer of the checkpoint that covers the records up to each
    /// position.
    checkpoints: BTreeMap<Seq, LeaderUuid>,
    /// The writer whose last truncate did not land.
    mute: Option<LeaderUuid>,
    /// See [`Reigns::hold_truncates`].
    holds_truncates: bool,
    /// The machines whose last start served to its end.
    served: BTreeSet<String>,
}

/// The request of a record of the control journal.
fn request(record: &[u8]) -> Option<RequestId> {
    match command(record)? {
        Command::Create { request, .. }
        | Command::CreateNamespace { request, .. }
        | Command::CreateTenant { request, .. } => Some(request),
        _ => None,
    }
}

/// The command of a record of the control journal.
fn command(record: &[u8]) -> Option<Command> {
    match Record::decode(record)? {
        Record::Command(bytes) => Cell::decode(&bytes),
        _ => None,
    }
}

impl Inner {
    /// Who has the turn, after every record below the first one that no read showed.
    ///
    /// A member reads several pages at once, so a later record can show while the
    /// read of the one before it is under way. No member folded a record above such
    /// a gap: each one folds the records in their order.
    /// [`Reigns::shows_every_record`] judges a record that is lost.
    fn turn(&mut self) -> Option<Turn> {
        if self.truth.0 != self.acts.len() {
            self.truth = (self.acts.len(), Truth::below_a_gap(&self.acts));
        }
        self.truth.1.turns.last().copied().flatten()
    }

    /// When the start `life` sent the last beat that counts for its open session: a
    /// majority of the registers in force took one of that moment or later. The join
    /// counts as one. `None` when the records show no open session of it.
    fn counted(&mut self, life: Life) -> Result<Option<Duration>, String> {
        self.turn();
        let sessions = &self.truth.1.sessions;
        let Some(session) = sessions
            .iter()
            .find(|one| one.life == life && one.end.is_none())
        else {
            return Ok(None);
        };
        let joined = self.joined.get(&life).copied().unwrap_or_default();
        let Some((_, took)) = self.beats.get(&life).filter(|(of, _)| *of == session.join) else {
            return Ok(Some(joined));
        };
        let is_in_force = |place: usize| session.set.is_none_or(|set| set >> place & 1 == 1);
        let mut took: Vec<_> = took
            .iter()
            .enumerate()
            .filter(|(place, _)| is_in_force(*place))
            .map(|(_, sent)| *sent)
            .collect();
        took.sort_unstable();
        // Below the times of a majority.
        let below = took.len().checked_sub(1).ok_or("no register is in force")? / 2;
        Ok(Some(took[below].unwrap_or(joined).max(joined)))
    }

    fn has_turn(&mut self, life: Life) -> bool {
        self.turn().is_some_and(|(_, holder)| holder == life)
    }

    fn fold(&mut self) {
        let Some(cell) = &mut self.cell else {
            return;
        };
        while let Some(record) = self.control.get(&self.next) {
            if let Some(command) = command(record) {
                let twice = request(record).filter(|request| self.made.contains(request));
                let twice = twice.map(|request| {
                    let at = self.next;
                    format!("create: {request:?} has a second record, at {at}")
                });
                self.born_wrong = self.born_wrong.take().or(twice);
                let born = match &command {
                    Command::Create { booking, .. } => seats::few_spares(cell, booking),
                    _ => None,
                };
                let takes = match &command {
                    Command::Withdraw { journal, role, .. } => Some((*journal, *role)),
                    _ => None,
                };
                // The machines and the program judge what else it did.
                let did = cell.apply(Seq(self.next), command);
                self.born_wrong = self.born_wrong.take().or(born.filter(|_| did.is_ok()));
                if did.is_ok() {
                    self.made.extend(request(record));
                    self.taken_out.extend(takes);
                    for booking in cell.bookings() {
                        for id in &booking.matchmakers.left {
                            if self.matchmakers_left.insert((booking.journal, *id)) {
                                self.matchmakers_new.push((booking.journal, *id));
                            }
                        }
                    }
                }
                for created in journals(cell) {
                    let now = cell.describe(&created.entry.booking);
                    let all = self.described.entry(now.booking().journal).or_default();
                    if all.last().is_none_or(|(_, last)| *last != now) {
                        all.push((self.next, now));
                    }
                }
            }
            self.next += 1;
        }
    }

    /// The journal took a record of `writer` at `at`: it is below the place
    /// where the next writer took the journal.
    fn fence(&self, writer: LeaderUuid) -> Result<(), String> {
        let Some(wrote) = self.wrote.get(&writer) else {
            return Ok(());
        };
        match self.taken.get(&Some(writer)) {
            Some((next, from)) if wrote >= from => Err(format!(
                "reign: {writer:?} wrote at {wrote}, after {next:?} took the journal at {from}"
            )),
            _ => Ok(()),
        }
    }
}

/// Whether `one` is a version of `all` that was still the last one after the
/// record at `asked`. Each version comes with the position that made it.
fn is_one_of<T: PartialEq>(all: &[(u64, T)], one: &T, asked: Option<Seq>) -> bool {
    let ends = all.iter().skip(1).map(|(at, _)| Some(*at));
    all.iter()
        .zip(ends.chain([None]))
        .filter(|(_, end)| end.is_none_or(|end| asked.is_none_or(|asked| end > asked.0)))
        .any(|((_, version), _)| version == one)
}

fn keep(records: &mut BTreeMap<u64, Vec<u8>>, at: u64, record: &[u8]) -> Result<(), String> {
    let first = records.entry(at).or_insert_with(|| record.to_vec());
    if first == record {
        Ok(())
    } else {
        Err(format!("one journal: two records at position {at}"))
    }
}

impl Reigns {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The number of a start of the machine at `ip`.
    #[must_use]
    pub fn new_life(&self, ip: &str) -> Life {
        let mut inner = self.lock();
        inner.lives += 1;
        let life = inner.lives;
        inner.ips.insert(life, ip.to_owned());
        life
    }

    /// The ip of the machine that has the turn.
    #[must_use]
    pub fn holder(&self) -> Option<String> {
        let mut inner = self.lock();
        let (_, life) = inner.turn()?;
        inner.ips.get(&life).cloned()
    }

    /// Whether most of the registers in force run, where `runs` says it of each register.
    /// With fewer, no controller can take the turn. Not while a record is on its way: it
    /// can name another set.
    #[must_use]
    pub fn keeps_registers(&self, runs: &[bool]) -> bool {
        let mut inner = self.lock();
        inner.turn();
        if inner.truth.1.end() < inner.acts.len() as u64 {
            return false;
        }
        let set = inner.truth.1.set;
        let is_in_force = |place: usize| set.is_none_or(|set| set >> place & 1 == 1);
        let in_force = || (0..).zip(runs).filter(|(place, _)| is_in_force(*place));
        let left = in_force().filter(|(_, runs)| **runs).count();
        2 * left > in_force().count()
    }

    /// The cell is formed with `plan`.
    pub fn formed(&self, plan: &Plan) {
        self.lock().cell.get_or_insert_with(|| Cell::formed(plan));
    }

    /// The state of the cell, after every record that somebody read. `None`
    /// before the cell is formed.
    #[must_use]
    pub fn cell(&self) -> Option<Cell> {
        let mut inner = self.lock();
        inner.fold();
        inner.cell.clone()
    }

    /// Where the tasks of `journal` run now, after every record that somebody read:
    /// also for the two journals of the cell itself, which
    /// [`described`](Self::described) leaves out. `None` before the plan of the
    /// cell is known.
    ///
    /// # Panics
    ///
    /// When no record books `journal`: a machine runs only a task that it read.
    #[must_use]
    pub fn booked(&self, journal: JournalId) -> Option<Description> {
        let mut inner = self.lock();
        inner.fold();
        let cell = inner.cell.as_ref()?;
        let booking = cell.bookings().find(|one| one.journal == journal);
        Some(cell.describe(booking.expect("a booking of each journal that runs")))
    }

    /// Each description that the control journal gave of `journal`, which a
    /// person created, the oldest first, with the position of the record that
    /// made it.
    #[must_use]
    pub fn described(&self, journal: JournalId) -> Vec<(Seq, Description)> {
        let mut inner = self.lock();
        inner.fold();
        let all = inner.described.get(&journal).into_iter().flatten();
        all.map(|(at, one)| (Seq(*at), one.clone())).collect()
    }

    /// Whether `description` is what the control journal said of its journal
    /// at one position, after the record at `asked` if there is one. The
    /// booking of a journal grows, and a machine answers from what it read,
    /// so an answer may be older than the end of the control journal, and
    /// never older than the position that the request asks for.
    #[must_use]
    pub fn held(&self, description: &Description, asked: Option<Seq>) -> bool {
        let mut inner = self.lock();
        inner.fold();
        let all = inner.described.get(&description.booking().journal);
        all.is_some_and(|all| is_one_of(all, description, asked))
    }

    /// The control journal showed `records` from `from`.
    ///
    /// # Errors
    ///
    /// It showed other ones before, a journal is born with too few spares, or
    /// one request has two records.
    pub fn control(&self, from: Seq, records: &[Value]) -> Result<(), String> {
        let mut inner = self.lock();
        for (at, record) in (from.0..).zip(records) {
            keep(&mut inner.control, at, record.as_bytes())?;
        }
        inner.fold();
        inner.born_wrong.clone().map_or(Ok(()), Err)
    }

    /// The matchmakers whose seat the cell gave to another machine since the last call.
    pub(crate) fn matchmakers_left(&self) -> Vec<(JournalId, MatchmakerId)> {
        std::mem::take(&mut self.lock().matchmakers_new)
    }

    /// The nodes and the matchmakers that the cell took out since the last call.
    pub(crate) fn taken_out(&self) -> Vec<(JournalId, Role)> {
        std::mem::take(&mut self.lock().taken_out)
    }

    /// Whether the cell has the node or the matchmaker `task` in the booking of its
    /// journal: it did not take it out. `true` when the harness read no such booking.
    pub(crate) fn books_voter(&self, task: Task) -> bool {
        self.asks_booking(task, |booking| {
            let mut nodes = booking.nodes.all().map(|(id, _)| Role::Node(id));
            let mut matchmakers = booking
                .matchmakers
                .all()
                .map(|(id, _)| Role::Matchmaker(id));
            nodes.any(|role| role == task.role) || matchmakers.any(|role| role == task.role)
        })
    }

    /// Whether the node or the matchmaker `task` has its seat: no other one took it.
    pub(crate) fn has_seat(&self, task: Task) -> bool {
        self.books_voter(task) && self.asks_booking(task, |one| !one.was_left(task.role))
    }

    /// Asks `what` of the booking of the journal of `task`. `true` when there is none.
    fn asks_booking(&self, task: Task, what: impl Fn(&Booking) -> bool) -> bool {
        let inner = self.lock();
        let mut bookings = inner.cell.iter().flat_map(Cell::bookings);
        let booking = bookings.find(|one| one.journal == task.journal);
        booking.is_none_or(what)
    }

    /// A read of the journal of the election showed `records` from `from`.
    ///
    /// # Errors
    ///
    /// Another read showed other ones.
    pub fn election(&self, from: Seq, records: &[Value]) -> Result<(), String> {
        let mut inner = self.lock();
        for (at, record) in (from.0..).zip(records) {
            let record = record.as_bytes();
            keep(&mut inner.election, at, record)?;
            let asked = act(record, |candidate, _| {
                inner.candidates.get(&candidate).copied().unwrap_or(0)
            });
            inner.acts.insert(at, asked);
        }
        Ok(())
    }

    /// A read of the whole journal of the election ended at `end`. So every record
    /// below it showed, also each one that the journal let go: a member truncates
    /// only what the members read.
    ///
    /// # Errors
    ///
    /// No read showed one of them.
    pub fn shows_every_record(&self, end: Seq) -> Result<(), String> {
        let mut inner = self.lock();
        inner.turn();
        let gap = inner.truth.1.end();
        if gap < end.0 {
            return Err(format!("reign: nobody read the record at position {gap}"));
        }
        Ok(())
    }

    /// The start `life` of a machine sends `record` to the journal of the
    /// election `now`.
    pub fn joins(&self, life: Life, record: &[u8], now: Duration) {
        act(record, |candidate, _| {
            let mut inner = self.lock();
            inner.candidates.insert(candidate, life);
            inner.joined.insert(life, now);
            life
        });
    }

    /// The controller of `life` is about to do `step`.
    ///
    /// # Errors
    ///
    /// Another machine has the turn, or nobody.
    pub fn step(&self, life: Life, step: Step) -> Result<(), String> {
        let mut inner = self.lock();
        inner.steps.insert(life, step);
        if matches!(step, Step::Wait | Step::Resign) || inner.has_turn(life) {
            return Ok(());
        }
        let turn = inner.turn();
        Err(format!(
            "reign: start {life} does {step:?}, and the turn is {turn:?}"
        ))
    }

    /// The controller of `life` is about to do `step`.
    ///
    /// # Errors
    ///
    /// It breaks a rule of [`Tries`].
    pub fn tries(&self, life: Life, step: Step) -> Result<(), String> {
        let mut inner = self.lock();
        let turn = inner.turn().filter(|(_, holder)| *holder == life);
        let Some((term, _)) = turn else {
            // It does not know yet that its term ended.
            inner.tries.remove(&life);
            return Ok(());
        };
        let sent = inner.asked.get(&life).copied().unwrap_or_default();
        let tries = inner.tries.entry(life).or_default();
        tries.step(step, term, sent)
    }

    /// `act` on what the controller of `life` tries.
    pub fn trying<T>(&self, life: Life, act: impl FnOnce(&mut Tries) -> T) -> T {
        act(self.lock().tries.entry(life).or_default())
    }

    /// The control journal refused a call of the start `life` `now`.
    pub fn refuses(&self, life: Life, now: Duration) {
        self.lock().tries.entry(life).or_default().refused(now);
    }

    /// A write of the control journal that the start `life` sent has no
    /// answer `now`.
    pub fn silent(&self, life: Life, now: Duration) {
        self.lock().tries.entry(life).or_default().silent(now);
    }

    /// Does a controller serve now?
    #[must_use]
    pub fn serves(&self) -> bool {
        self.serving().is_some()
    }

    /// The start whose controller serves now.
    #[must_use]
    pub fn serving(&self) -> Option<Life> {
        let mut inner = self.lock();
        let holder = inner.turn().map(|(_, life)| life);
        holder.filter(|life| inner.steps.get(life) == Some(&Step::Serve))
    }

    /// The ip of the machine whose controller serves now.
    #[must_use]
    pub fn serving_ip(&self) -> Option<String> {
        let life = self.serving()?;
        self.lock().ips.get(&life).cloned()
    }

    /// Did the controller of `life` give its turn up itself?
    #[must_use]
    pub fn resigned(&self, life: Life) -> bool {
        self.lock().steps.get(&life) == Some(&Step::Resign)
    }

    /// The term of the turn that the start `life` has.
    #[must_use]
    pub fn term_of(&self, life: Life) -> Option<u64> {
        let turn = self.lock().turn();
        turn.filter(|(_, holder)| *holder == life)
            .map(|(term, _)| term)
    }

    /// Does the start `life` have the turn?
    #[must_use]
    pub fn has_turn(&self, life: Life) -> bool {
        self.lock().has_turn(life)
    }

    /// Does the reign of `life` go on with `step` after it waited in the same
    /// term? A new reign, and one that was refused, takes the journal first.
    #[must_use]
    pub fn goes_on(&self, life: Life, step: Step) -> bool {
        let mut inner = self.lock();
        if step == Step::Wait {
            inner.waits.insert(life);
            return false;
        }
        inner.waits.remove(&life) && !matches!(step, Step::Lead(_) | Step::Resign)
    }

    /// The journal of the election answered a call that the start `life` sent at
    /// `sent`. A lease of it begins at such a moment, or before.
    pub fn hears(&self, life: Life, sent: Duration) {
        self.lock().asked.insert(life, sent);
    }

    /// The `register` of this many took the beat of `session` that the start `life`
    /// sent at `sent`.
    pub fn beats(
        &self,
        life: Life,
        session: u64,
        (register, count): (usize, usize),
        sent: Duration,
    ) {
        let mut inner = self.lock();
        let new = || (session, vec![None; count]);
        let last = inner.beats.entry(life).or_insert_with(new);
        if last.0 < session {
            *last = new();
        }
        if last.0 == session {
            last.1[register] = last.1[register].max(Some(sent));
        }
    }

    /// The controller of `life` sends `now` a call that changes the control
    /// journal, and no lease is longer than `lease`.
    ///
    /// # Errors
    ///
    /// Another machine has the turn, or nobody, or the lease ran out.
    pub fn changes(&self, life: Life, now: Duration, lease: Duration) -> Result<(), String> {
        let mut inner = self.lock();
        let asked = inner.asked.get(&life).copied().unwrap_or_default();
        let sent = inner
            .counted(life)?
            .map_or(asked, |counted| counted.min(asked));
        if now > sent + lease {
            return Err(format!(
                "reign: start {life} changes the control journal at {now:?}, and its lease of \
                 {sent:?} ran out"
            ));
        }
        if inner.has_turn(life) {
            return Ok(());
        }
        let turn = inner.turn();
        Err(format!(
            "reign: start {life} changes the control journal, and the turn is {turn:?}"
        ))
    }

    /// A machine is about to send `taking`.
    ///
    /// # Errors
    ///
    /// Its last step is not to take the journal with this writer.
    pub fn takes(&self, taking: Taking) -> Result<(), String> {
        let step = self.lock().steps.get(&taking.life).copied();
        if step == Some(Step::Lead(taking.new)) {
            return Ok(());
        }
        Err(format!(
            "reign: {taking:?} takes the control journal, and its last step is {step:?}"
        ))
    }

    /// `taking` goes to the journal now.
    pub fn sends(&self, taking: Taking) {
        let mut inner = self.lock();
        inner.sent.entry(taking.new).or_default().insert(taking.old);
    }

    /// An answer of the control journal showed `view`. Its writer took the
    /// journal at the next position of the view or below, also when the answer
    /// to its own call was lost.
    ///
    /// # Errors
    ///
    /// Two writers replaced the same one, or the writer before this one wrote
    /// later.
    pub fn sees(&self, view: &JournalView) -> Result<(), String> {
        let Some(new) = view.leader else {
            return Ok(());
        };
        let from = view.next_seq;
        let mut inner = self.lock();
        inner.writers.insert(new);
        // A machine that asked again after a lost answer can name two writers.
        // Then the one that it replaced is not known.
        let old = inner.sent.get(&new).filter(|olds| olds.len() == 1);
        let Some(old) = old.and_then(|olds| olds.first().copied()) else {
            return Ok(());
        };
        let first = inner.taken.entry(old).or_insert((new, from.0));
        if first.0 != new {
            return Err(format!("reign: {first:?} and {new:?} replaced {old:?}"));
        }
        first.1 = first.1.min(from.0);
        old.map_or(Ok(()), |old| inner.fence(old))
    }

    /// The journal took a record of `writer` at `at`.
    ///
    /// # Errors
    ///
    /// Another writer took the journal before.
    pub fn wrote(&self, writer: LeaderUuid, at: Seq) -> Result<(), String> {
        let mut inner = self.lock();
        let last = inner.wrote.entry(writer).or_default();
        *last = at.0.max(*last);
        inner.fence(writer)
    }

    /// How many writers took the control journal.
    #[must_use]
    pub fn wins(&self) -> usize {
        self.lock().writers.len()
    }

    /// Makes `taking` late, and also cuts its machine from the journal of the
    /// election when `cut` says so. `false` when another call is late.
    #[must_use]
    pub fn delay(&self, taking: Taking, cut: bool) -> bool {
        let mut inner = self.lock();
        if inner.late.is_some() {
            return false;
        }
        inner.late = Some(taking);
        inner.strikes += 1;
        inner.cut = cut;
        inner.came_late.insert(taking.new);
        true
    }

    /// Was a call that takes the control journal late in this run?
    #[must_use]
    pub fn had_a_late_call(&self) -> bool {
        !self.lock().came_late.is_empty()
    }

    /// The machine of the controller of `life` stops at the next read of it.
    pub fn strike(&self, life: Life) {
        self.lock().struck = Some(life);
    }

    /// Must the machine of `life` stop now ([`Reigns::strike`])? It answers yes
    /// one time.
    #[must_use]
    pub fn is_struck(&self, life: Life) -> bool {
        self.lock().struck.take_if(|one| *one == life).is_some()
    }

    /// A read of the start `life` is slow until `past` the start of its lease.
    /// Does nothing when it is so already. Each machine has its own clock, so
    /// this compares times of one start only. With `is_mute`, its reads get no answer in
    /// that time. Answers whether it does it.
    #[must_use]
    pub fn stall(&self, life: Life, past: Duration, is_mute: bool) -> bool {
        let mut inner = self.lock();
        if let Some(sent) = inner.asked.get(&life).copied()
            && inner
                .stall
                .is_none_or(|(one, until, _)| one != life || until < sent)
        {
            inner.stall = Some((life, sent + past, is_mute));
            inner.strikes += 1;
            return true;
        }
        false
    }

    /// How many late calls and slow reads struck since a controller last answered
    /// for a creation.
    #[must_use]
    pub fn strikes(&self) -> usize {
        self.lock().strikes
    }

    /// How long the reads of the start `life` are still slow, and whether they get no
    /// answer.
    #[must_use]
    pub fn stalled(&self, life: Life, now: Duration) -> Option<(Duration, bool)> {
        let (_, until, is_mute) = self.lock().stall.filter(|(one, ..)| *one == life)?;
        let left = until.checked_sub(now).filter(|left| !left.is_zero())?;
        Some((left, is_mute))
    }

    /// The controller of `life` does a [`Step::Serve`], and the disks of the
    /// machines `lost` are gone.
    pub fn looks(&self, life: Life, lost: BTreeSet<MachineId>) {
        let mut inner = self.lock();
        let of_life = inner.lost.entry(life).or_default();
        of_life[0] = of_life[1].replace(lost);
    }

    /// The controller of `life` sends `record`. Before it books a new journal
    /// it does one step to read the control journal, then it asks each machine
    /// for its id, and then it does one more step. So a member on a machine
    /// that was lost at the first of these steps is on a machine that did not
    /// answer.
    ///
    /// A write that [`Step::Settle`] sends again is no new booking.
    ///
    /// # Errors
    ///
    /// A new journal has such a member, or it comes with no such two steps.
    pub fn books(&self, life: Life, record: &[u8]) -> Result<(), String> {
        let inner = self.lock();
        let Some(Command::Create { booking, .. }) = command(record) else {
            return Ok(());
        };
        let step = inner.steps.get(&life);
        if step == Some(&Step::Settle) {
            return Ok(());
        }
        let id = booking.journal.0;
        let looks = inner.lost.get(&life).filter(|_| step == Some(&Step::Serve));
        let Some([Some(lost), _]) = looks else {
            return Err(format!(
                "seats: {id:x} is born before the controller looked"
            ));
        };
        seats::member_on(&booking, lost).map_or(Ok(()), |member| {
            Err(format!("seats: {id:x} is born with {member}, which lost its disk before the controller looked"))
        })
    }

    /// The last step of the start `life`.
    #[must_use]
    pub fn last_step(&self, life: Life) -> Option<Step> {
        self.lock().steps.get(&life).copied()
    }

    /// Whether the start `life` is cut from the journal of the election.
    #[must_use]
    pub fn is_cut(&self, life: Life, now: Duration) -> bool {
        if self.stalled(life, now).is_some() {
            return true;
        }
        let inner = self.lock();
        inner.cut && inner.late.is_some_and(|late| late.life == life)
    }

    /// Whether `taking` is the call that is late.
    #[must_use]
    pub fn is_late(&self, taking: Taking) -> bool {
        self.lock().late == Some(taking)
    }

    /// The late call of another machine, which the network brings just before
    /// `taking`. It is not late any more.
    #[must_use]
    pub fn comes_before(&self, taking: Taking) -> Option<Taking> {
        let mut inner = self.lock();
        let late = inner.late.filter(|late| late.life != taking.life)?;
        inner.late = None;
        Some(late)
    }

    /// The call `taking` goes on its way, late or not.
    pub fn leaves(&self, taking: Taking) {
        let mut inner = self.lock();
        if inner.late == Some(taking) {
            inner.late = None;
            inner.came_late.remove(&taking.new);
        }
    }

    /// Whether the call of `writer` was late.
    #[must_use]
    pub fn came_late(&self, writer: Option<LeaderUuid>) -> bool {
        writer.is_some_and(|writer| self.lock().came_late.contains(&writer))
    }

    /// A request that created something.
    #[must_use]
    pub fn made(&self) -> Option<RequestId> {
        self.lock().made.first().copied()
    }

    /// The start `life` wrote `record`. Does it answer a caller next?
    #[must_use]
    pub fn owes(&self, life: Life, record: &[u8]) -> bool {
        let asked = request(record);
        if let Some(request) = asked {
            self.lock().open.insert(request, life);
        }
        asked.is_some()
    }

    /// `leader` wrote `records`. Do they end a checkpoint?
    #[must_use]
    pub fn checkpoints(&self, leader: LeaderUuid, records: &[Value]) -> bool {
        let ended = records.iter().find_map(|one| match Record::decode(one) {
            Some(Record::End { covers_up_to, .. }) => Some(covers_up_to),
            _ => None,
        });
        if let Some(covers) = ended {
            self.lock().checkpoints.insert(covers, leader);
        }
        ended.is_some()
    }

    /// Whether another writer than `leader` wrote the checkpoint that covers
    /// the records up to `up_to`.
    #[must_use]
    pub fn is_checkpoint_of_another(&self, leader: LeaderUuid, up_to: Seq) -> bool {
        let writer = self.lock().checkpoints.get(&up_to).copied();
        writer.is_some_and(|writer| writer != leader)
    }

    /// The last truncate of the control journal: its writer when it did not
    /// land.
    pub fn mutes(&self, writer: Option<LeaderUuid>) {
        self.lock().mute = writer;
    }

    /// Whether the last truncate of `writer` did not land.
    #[must_use]
    pub fn is_mute(&self, writer: LeaderUuid) -> bool {
        self.lock().mute == Some(writer)
    }

    /// The control journal answers no truncate until a creation lands after a
    /// lost one, also in the quiet tail.
    pub fn hold_truncates(&self, held: bool) {
        let mut inner = self.lock();
        inner.holds_truncates = held;
        if held {
            inner.mute = None;
        }
    }

    /// Whether a truncate of that time was lost, and no creation landed yet.
    #[must_use]
    pub fn waits_for_a_creation(&self) -> bool {
        let inner = self.lock();
        inner.holds_truncates && inner.mute.is_some()
    }

    /// See [`Reigns::hold_truncates`].
    #[must_use]
    pub fn holds_truncates(&self) -> bool {
        self.lock().holds_truncates
    }

    /// The caller of `asked` got its answer.
    pub fn answered(&self, asked: RequestId) {
        let mut inner = self.lock();
        inner.open.remove(&asked);
        inner.strikes = 0;
    }

    /// The machine of `life` stopped. Did it owe an answer?
    #[must_use]
    pub fn stopped(&self, life: Life) -> bool {
        let mut inner = self.lock();
        let before = inner.open.len();
        inner.open.retain(|_, writer| *writer != life);
        inner.open.len() < before
    }

    /// The start `life` of a machine ends, so its controller serves no more.
    pub fn ends(&self, life: Life) {
        if self.serving() == Some(life) {
            let mut inner = self.lock();
            inner.steps.remove(&life);
            let ip = inner.ips[&life].clone();
            inner.served.insert(ip);
        }
    }

    /// Did the controller of the start before this one serve until its machine
    /// at `ip` stopped? Each start of a machine asks it one time.
    #[must_use]
    pub fn served_before(&self, ip: &str) -> bool {
        self.lock().served.remove(ip)
    }

    /// Whether the control journal holds the record of `asked`.
    #[must_use]
    pub fn holds(&self, asked: RequestId) -> bool {
        let inner = self.lock();
        inner
            .control
            .values()
            .any(|one| request(one) == Some(asked))
    }
}

pub(crate) fn encoded(command: &Command) -> Vec<u8> {
    let record = Record::Command(Cell::encode(command)).encode();
    record.as_bytes().to_vec()
}

/// Whether `record` books a new journal.
#[must_use]
pub fn creates_one(record: &[u8]) -> bool {
    matches!(command(record), Some(Command::Create { .. }))
}

/// Whether `record` registers a machine.
#[must_use]
pub fn registers(record: &[u8]) -> bool {
    matches!(command(record), Some(Command::Register { .. }))
}

/// Whether `record` evens out the machines.
#[must_use]
pub fn evens_out(record: &[u8]) -> bool {
    matches!(command(record), Some(Command::Balance { .. }))
}

/// Whether `record` gives the seats of a lost machine.
#[must_use]
pub fn seats_one(record: &[u8]) -> bool {
    matches!(command(record), Some(Command::Seat { .. }))
}

/// `record` with no spare of any kind, when it creates a journal.
#[must_use]
pub fn without_spares(record: &[u8]) -> Option<Vec<u8>> {
    let mut command = command(record)?;
    let Command::Create { booking, .. } = &mut command else {
        return None;
    };
    booking.nodes.spares.clear();
    booking.matchmakers.spares.clear();
    Some(encoded(&command))
}

/// Whether `record` gives other machines nodes or matchmakers of silent ones, and no
/// other task.
#[must_use]
pub fn gives_a_spare_alone(record: &[u8]) -> bool {
    matches!(
        command(record),
        Some(Command::Replace { moves }) if moves.iter().all(|one| !has_a_helper(one))
    )
}

/// The record that takes out the first node, or with `matchmaker` the first matchmaker,
/// whose place `record` gives to another machine of `cell`. No matchmaker agreed to it
/// yet, or the journal did not release it yet. `None` when `record` replaces no such
/// task.
#[must_use]
pub fn takes_out_at_once(at: Seq, record: &[u8], cell: &Cell, matchmaker: bool) -> Option<Vec<u8>> {
    let command = command(record)?;
    let Command::Replace { .. } = &command else {
        return None;
    };
    let mut cell = cell.clone();
    cell.apply(at, command).ok()?;
    let early = cell.bookings().find_map(|booking| {
        let (role, on) = if matchmaker {
            let mut matchmakers = booking.matchmakers.all();
            let left = matchmakers.find(|(id, _)| booking.matchmakers.left.contains(id));
            left.map(|(id, on)| (Role::Matchmaker(id), on))?
        } else {
            let mut nodes = booking.nodes.all();
            let left = nodes.find(|(id, _)| booking.nodes.left.contains(id));
            left.map(|(id, on)| (Role::Node(id), on))?
        };
        Some(Command::Withdraw {
            tenant: booking.tenant,
            journal: booking.journal,
            role,
            on,
        })
    });
    Some(encoded(&early?))
}

/// Whether `one` gives another machine a task with no vote.
fn has_a_helper(one: &Move) -> bool {
    !one.places.is_empty() || one.controller.is_some()
}

/// `record` with no node and no matchmaker, when it gives the tasks of silent machines
/// to others. A move that gives nothing else leaves the record, and `None` when no move
/// is left.
#[must_use]
pub fn without_new_spares(record: &[u8]) -> Option<Vec<u8>> {
    let mut command = command(record)?;
    let Command::Replace { moves } = &mut command else {
        return None;
    };
    for one in moves.iter_mut() {
        (one.node, one.matchmaker) = (None, None);
    }
    moves.retain(has_a_helper);
    (!moves.is_empty()).then(|| encoded(&command))
}

/// `record` with its first member on `lost`, when it creates a journal.
#[must_use]
pub fn on_a_lost_machine(record: &[u8], lost: MachineId) -> Option<Vec<u8>> {
    let mut command = command(record)?;
    let Command::Create { booking, .. } = &mut command else {
        return None;
    };
    *booking.nodes.members.values_mut().next()? = lost;
    Some(encoded(&command))
}

/// The record of `other`, in the place of `record`. `None` when `record`
/// carries no request.
#[must_use]
pub fn instead_of_request(record: &[u8], other: &Command) -> Option<Vec<u8>> {
    request(record).map(|_| encoded(other))
}

/// `record` with the request id of `first`, an older record. `None` when one of
/// the two carries no request.
#[must_use]
pub fn same_request(record: &[u8], first: RequestId) -> Option<Vec<u8>> {
    let mut command = command(record)?;
    match &mut command {
        Command::Create { request, .. } | Command::CreateTenant { request, .. } => {
            *request = first;
        }
        _ => return None,
    }
    Some(encoded(&command))
}

/// `record` with another request id, as a controller that draws a new one for
/// each write would leave it. `None` when it carries no request.
#[must_use]
pub fn other_request(record: &[u8]) -> Option<Vec<u8>> {
    let mut command = command(record)?;
    match &mut command {
        Command::Create { request, .. }
        | Command::CreateNamespace { request, .. }
        | Command::CreateTenant { request, .. } => {
            request.0 = !request.0;
        }
        _ => return None,
    }
    Some(encoded(&command))
}

#[cfg(test)]
pub(crate) mod tests {
    use std::net::SocketAddr;

    use paros_control::cell::{
        CellId, CellIds, JournalName, NamespaceName, TenantId, UniverseId, WriteLimits,
    };

    use super::*;

    fn view(leader: u128, next: u64) -> JournalView {
        JournalView {
            leader: Some(LeaderUuid(leader)),
            next_seq: Seq(next),
            first_seq: Seq(0),
        }
    }

    fn taking(life: Life, new: u128, old: Option<u128>) -> Taking {
        Taking {
            life,
            new: LeaderUuid(new),
            old: old.map(LeaderUuid),
        }
    }

    /// The records at 4 and 9 made the versions `a` and `b`.
    #[test]
    fn an_answer_is_a_version_that_the_position_allows() {
        let all = [(4, 'a'), (9, 'b')];
        let is_right = |one, asked: Option<u64>| is_one_of(&all, &one, asked.map(Seq));
        assert!(is_right('a', None) && is_right('b', None));
        assert!(is_right('a', Some(4)) && is_right('a', Some(8)));
        assert!(is_right('b', Some(4)) && is_right('b', Some(20)));
        // Its reader named a position where `b` was the last version.
        assert!(!is_right('a', Some(9)));
        // The control journal never held it.
        assert!(!is_right('c', None) && !is_right('c', Some(4)));
    }

    /// Three registers of five are in force, and the loss of two of them stops the
    /// election, also while the two others run.
    #[test]
    fn a_small_set_of_registers_lives_through_one_loss() {
        let reigns = Reigns::default();
        assert!(reigns.keeps_registers(&[false, true, false, true, true]));
        let join = Act::Join {
            candidate: 1,
            life: 1,
        };
        let hand = Act::Hand {
            session: 0,
            set: 0b01101,
        };
        reigns.lock().acts.extend([(0, join), (1, hand)]);
        assert!(reigns.keeps_registers(&[false, true, true, true, true]));
        assert!(!reigns.keeps_registers(&[false, true, false, true, true]));
        assert!(reigns.keeps_registers(&[true, false, true, false, false]));
    }

    /// The answer to the call of the second writer is lost: a later read
    /// shows that it took the journal.
    #[test]
    fn a_write_after_a_takeover_with_a_lost_answer_is_red() {
        let reigns = Reigns::default();
        reigns.sends(taking(1, 1, None));
        assert_eq!(reigns.sees(&view(1, 0)), Ok(()));
        assert_eq!(reigns.wrote(LeaderUuid(1), Seq(0)), Ok(()));
        reigns.sends(taking(2, 2, Some(1)));
        assert_eq!(reigns.wrote(LeaderUuid(1), Seq(1)), Ok(()));
        assert_eq!(reigns.sees(&view(2, 2)), Ok(()));
        assert_eq!(reigns.wins(), 2);
        assert_eq!(reigns.wrote(LeaderUuid(2), Seq(2)), Ok(()));
        assert!(reigns.wrote(LeaderUuid(1), Seq(3)).is_err());
    }

    #[test]
    fn two_writers_that_replace_the_same_one_are_red() {
        let reigns = Reigns::default();
        reigns.sends(taking(1, 1, None));
        reigns.sends(taking(2, 2, None));
        assert_eq!(reigns.sees(&view(1, 0)), Ok(()));
        assert!(reigns.sees(&view(2, 0)).is_err());
    }

    /// The records of an election: 1 joins, 2 joins, 1 resigns, and 3 joins.
    pub(crate) fn election() -> Vec<Value> {
        use paros_client::election::command::{CandidateId, Command, Session};
        use paros_replicated_state_machine::record::Record;

        let join = |candidate| Command::Join {
            candidate: CandidateId(candidate),
            sent: 0,
            data: Vec::new(),
        };
        let resign = Command::Resign {
            session: Session(Seq(0)),
        };
        let commands = [join(1), join(2), resign, join(3)];
        let all = commands.map(|command| Record::Command(command.encode()).encode());
        all.into()
    }

    /// The starts 1 to 3 sent the joins of [`election`].
    fn joined() -> (Reigns, Vec<Value>) {
        let (reigns, records) = (Reigns::default(), election());
        for (life, at) in [(1, 0), (2, 1), (3, 3)] {
            reigns.joins(life, records[at].as_bytes(), Duration::ZERO);
        }
        (reigns, records)
    }

    /// The start 1 has the turn, on a call at 0 s.
    pub(crate) fn led() -> Reigns {
        let (reigns, records) = joined();
        assert_eq!(reigns.election(Seq(0), &records[..1]), Ok(()));
        reigns
    }

    const LEASE: Duration = Duration::from_secs(1);

    /// A read of two pages at once: the later page shows first.
    #[test]
    fn a_record_on_its_way_is_no_red() {
        let (reigns, records) = joined();
        assert_eq!(reigns.election(Seq(0), &records[..1]), Ok(()));
        assert_eq!(reigns.election(Seq(2), &records[2..]), Ok(()));
        // The turn is the one of the records below the gap: not of start 3, which
        // has it when the judge passes over the gap.
        assert!(reigns.has_turn(1) && !reigns.has_turn(3));
        assert_eq!(reigns.step(1, Step::Serve), Ok(()));
        assert_eq!(reigns.changes(1, Duration::ZERO, LEASE), Ok(()));
        assert!(reigns.step(2, Step::Serve).is_err());
        assert!(reigns.changes(2, Duration::ZERO, LEASE).is_err());
        // The other page shows: the turn moves.
        assert_eq!(reigns.election(Seq(1), &records[1..2]), Ok(()));
        assert!(reigns.has_turn(2) && !reigns.has_turn(1));
        assert_eq!(reigns.step(2, Step::Serve), Ok(()));
        assert!(reigns.step(1, Step::Serve).is_err());
        assert!(reigns.changes(1, Duration::ZERO, LEASE).is_err());
    }

    /// A read of the whole journal ended at 4, and no read showed the record at 2.
    #[test]
    fn a_record_that_never_shows_is_red() {
        let (reigns, records) = joined();
        assert_eq!(reigns.shows_every_record(Seq(0)), Ok(()), "no record yet");
        assert_eq!(reigns.election(Seq(0), &records[..2]), Ok(()));
        assert_eq!(reigns.shows_every_record(Seq(2)), Ok(()));
        assert_eq!(reigns.election(Seq(3), &records[3..]), Ok(()));
        let why = reigns.shows_every_record(Seq(4)).expect_err("a gap");
        assert!(
            why.contains("nobody read the record at position 2"),
            "{why}"
        );
        assert_eq!(reigns.election(Seq(2), &records[2..3]), Ok(()));
        assert_eq!(reigns.shows_every_record(Seq(4)), Ok(()));
    }

    /// The controller steps, asks the machines, steps again, and books.
    #[test]
    fn a_journal_on_a_machine_that_was_lost_before_the_look_is_red() {
        let ids = CellIds {
            universe: UniverseId(0x0A11),
            cell: CellId(0xCE),
            tenant: TenantId(1),
            control: JournalId(2),
            election: JournalId(3),
        };
        let machines = (1..=5).map(|n| {
            let ip = [10, 0, 0, u8::try_from(n).expect("small")];
            (MachineId(n), SocketAddr::from((ip, 4500)))
        });
        let plan = Plan::new(ids, machines, WriteLimits::DEFAULT).expect("a plan");
        let booking = Cell::formed(&plan).control().clone();
        let member = *booking.nodes.members.values().next().expect("a member");
        let record = encoded(&Command::Create {
            namespace: NamespaceName::default(),
            name: JournalName::new("one").expect("a name"),
            request: RequestId(1),
            booking,
        });
        let reigns = Reigns::default();
        let looks = |step, lost: &[MachineId]| {
            reigns.lock().steps.insert(1, step);
            if step == Step::Serve {
                reigns.looks(1, lost.iter().copied().collect());
            }
        };
        looks(Step::Serve, &[]);
        assert!(reigns.books(1, &record).is_err(), "one look is not enough");
        looks(Step::Serve, &[member]);
        assert_eq!(
            reigns.books(1, &record),
            Ok(()),
            "lost after the first look"
        );
        looks(Step::Serve, &[member]);
        let why = reigns.books(1, &record).expect_err("lost before it");
        assert!(why.contains("lost its disk before"), "{why}");
        looks(Step::Settle, &[]);
        assert_eq!(reigns.books(1, &record), Ok(()), "an older write");
        looks(Step::Sync, &[]);
        assert!(reigns.books(1, &record).is_err(), "no step for a booking");
    }
}

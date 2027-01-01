//! The breaks that a judge must turn red. A break of the format rule changes
//! the manifest or the stores of a machine before it starts, as a wrong machine
//! would leave them. [`Break::StopsReading`], [`Break::StopsOnRefusal`],
//! [`Break::NeverReplaces`], [`Break::NeverBalances`], [`Break::NeverTruncates`] and
//! [`Break::TruncatesAtOnce`] change the settings of the machine.
//! [`Break::NoDiskless`], [`Break::WaitsForSeat`], [`Break::TwoProxyLeaders`]
//! and [`Break::TwoReplicas`] give a task a network that carries nothing.
//! With [`Break::KeepsMovedTasks`], a task runs for the record until its machine ends.
//! [`Break::StopsWithNoFault`] ends the machine from
//! outside. [`Break::StoresAnotherValue`] changes what a store writes,
//! [`Break::ForgetsARecord`] what a node answers (`journals.rs`), and
//! [`Break::OpensByNameAlone`] what a client asks (`wall.rs`).
//! [`Break::ServesAnyCell`], [`Break::NamesNoCell`], [`Break::StatusMistakesTheCell`] and
//! [`Break::StatusForgetsAnotherCell`] need a second cell (`neighbour.rs`).
//! [`Break::PastTheEdge`] stops more machines than a journal can lose, and
//! [`Break::InitTrustsMachines`] takes their disks (`program.rs`). [`Break::MatchmakersStay`] loses what the controllers of a
//! journal send, and [`Break::RetiresNodes`] adds a call to it (`watch.rs`).
//! [`Break::PassesOverARecord`] changes a record that a machine reads (`line.rs`).
//! The breaks of `status` change what
//! `parosctl` read, and [`Break::HealthHidesTask`] what the judge of the health
//! read (`status.rs`). The breaks of the clients of a created journal are in `chain.rs` and `chain/open.rs`,
//! and [`Break::ForgetsTheClaim`] is in `journals.rs`.
//! [`Break::ForgetsAStore`], [`Break::KeepsACall`], [`Break::HidesTheController`],
//! [`Break::HidesAWait`], [`Break::KeepsALead`] and [`Break::RecordingDraws`] are in
//! `numbers.rs`, and [`Break::LoadOfTwoWindows`] and [`Break::LoadSaysZero`] in
//! `load.rs`.
//! [`Break::NeverEnds`] holds the thread of the run (`program.rs`).
//! [`Break::LeadsWithNoBeat`] changes the calls of the registers ([`crate::beats`]).
//! The other ones change the calls of the control journal ([`crate::line`]). The
//! machine itself runs
//! unchanged.

use std::io;

use moonpool_sim::{RandomProvider, SimContext, StorageProvider};
use paros_control::cell::Entry;
use paros_journal::config::Role;
use paros_journal_moonpool::storage::{EntryList, JournalConfig, clear};

use crate::machine::DIR;
use crate::record::Record;
use crate::socket;

/// A break of a rule of the machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Break {
    /// A machine that lost its disk takes its old id again. Its manifest
    /// names no formatted store, so it formats every store again.
    FormatAgain,
    /// A machine that restarts lost the last "formatted" record of its
    /// manifest, or every record from the last one of a node, and kept the
    /// records before. It formats those stores again.
    OlderManifest,
    /// A machine that restarts lost its whole manifest, and no fault took it.
    LosesManifest,
    /// A machine that restarts lost the stores of its matchmakers, and no
    /// fault took them.
    LosesStore,
    /// A machine reads the control journal one time after it starts, and then
    /// only when a client asks for something that it does not hold.
    StopsReading,
    /// One machine, when it restarts, runs no task that keeps nothing on disk.
    /// The journals still answer on the tasks of the other machines.
    NoDiskless,
    /// A machine that lost its disk runs no task of the machine before it until
    /// it starts again with the seat.
    WaitsForSeat,
    /// The first proxy leader of each journal hears and sends nothing, so a
    /// journal has two. The loss of the machines of both ends its writes, because the
    /// controller of the cell gives their places to no other machine.
    TwoProxyLeaders,
    /// A machine forgets that it formatted the stores of its replicas, so it
    /// formats them again.
    ReplicaFormatsAgain,
    /// Each journal runs with two of its three replicas.
    TwoReplicas,
    /// At the end, two machines stop that carry nodes of one journal. A grid of
    /// 2 x 2 has then no whole row or no whole column.
    PastTheEdge,
    /// At the end, two machines that carry nodes or matchmakers in force of one
    /// journal of the cell lose their disks, and the harness reads the refusal of `cell
    /// init` as "ready". It shows that the judge sees a "ready" for a dead cell.
    InitTrustsMachines,
    /// The harness reads the "ready" of `cell init` as a refusal when a journal
    /// of the cell lost a quorum of its first members, and healed. It shows that
    /// the judge sees such a refusal.
    InitTrustsPlan,
    /// While a machine is held down at the end, the controllers of the journals
    /// say nothing to a matchmaker, so no set of matchmakers moves.
    MatchmakersStay,
    /// The controllers of the journals ask each node to retire. A member refuses,
    /// and a spare does it.
    RetiresNodes,
    /// A machine takes the control journal with no turn.
    LeadsWithoutTerm,
    /// A machine that began to take the control journal goes on after its lease
    /// ran out.
    LeadsLate,
    /// The beats of a machine reach no register, and it takes them for counted.
    LeadsWithNoBeat,
    /// A controller that is refused keeps its turn, and never takes the
    /// control journal again.
    StopsOnRefusal,
    /// The record of a creation holds another request id than the one of the
    /// client.
    NewIdOnRepeat,
    /// The failure detector of a machine never says that another one is dead, so its
    /// controller never says that a machine is silent.
    NeverSilent,
    /// A controller says nothing of one task of each machine.
    HealthHidesTask,
    /// The health check takes the answer of a new machine for the
    /// one of the machine that had its address before. The harness changes what
    /// the judge reads: it shows that the judge sees it. It also keeps
    /// the record that registers the new machine from the control journal, so
    /// that the machine stays at the old address. The check of the id itself has
    /// its tests in paros-control.
    HealthTrustsAddress,
    /// `parosctl <thing> status` takes a machine that does not answer for one that
    /// does.
    StatusTrustsSilence,
    /// `parosctl <thing> status` does not look which machine answers at an address.
    StatusTrustsAddress,
    /// `parosctl <thing> status` believes the first controller for ever.
    StatusKeepsController,
    /// `parosctl <thing> status` believes the first members of a journal for ever.
    StatusKeepsMembers,
    /// `status` does not know which tasks lost their store.
    StatusForgetsLostTasks,
    /// `parosctl <thing> status` does not look at the replicas, the proxy leaders, the
    /// batchers and the unbatchers.
    StatusForgetsRoles,
    /// `parosctl <thing> status` shows the spare tasks of a machine that lost its disk.
    StatusKeepsLostSpares,
    /// `parosctl <thing> status` gives the first number of records that it saw for ever.
    StatusKeepsRecords,
    /// `parosctl <thing> status` does not say the records, or counts one too many.
    StatusMiscountsRecords,
    /// `parosctl <thing> status` says that a journal which one program claimed is open
    /// to everyone, and the other way round.
    StatusMistakesTheWriter,
    /// `journal status` says that no controller waits, or that it waits for another
    /// member.
    StatusMistakesTheWait,
    /// `journal status` says that each controller decided just now.
    StatusForgetsTheTime,
    /// `parosctl <thing> status` says a wrong id: of its cell, or of the cell of a machine that
    /// is in another one.
    StatusMistakesTheCell,
    /// `parosctl <thing> status` says of one machine of another cell that it is silent.
    StatusForgetsAnotherCell,
    /// `parosctl namespace status` shows the journals of the whole tenant.
    StatusMixesNamespaces,
    /// `parosctl <thing> status` has no time limit for its facts.
    StatusHasNoLimit,
    /// A client of a created journal that takes the place again links to the
    /// last block that it wrote, not to the end of the chain.
    ChainKeepsItsEnd,
    /// A client of a created journal takes a write with no answer for one that
    /// landed.
    ChainTrustsSilence,
    /// A client of a created journal that appended and got no answer sends the records
    /// again as a new request.
    AppendsAgain,
    /// A client of a created journal claims it with one id each time.
    ClaimsWithOneId,
    /// A node of a created journal forgets that one program claimed it.
    ForgetsTheClaim,
    /// The controller registers an id that no machine has, at the address of
    /// a machine. It shows that the judge sees such a record; the check at the
    /// address itself has the test
    /// `a_machine_that_was_replaced_stops_when_its_old_disk_comes_back` of
    /// parosd.
    RegistersUnasked,
    /// A controller that is refused takes the control journal again at once. The
    /// harness adds the step: it shows that the judge sees it.
    TakesAgainAtOnce,
    /// A controller serves again while a write has no answer. The harness
    /// adds the step: it shows that the judge sees it.
    NeverSettles,
    /// A controller whose calls get no answer keeps its turn.
    NeverResigns,
    /// The record of a creation holds the request id of an older one.
    TwoRecords,
    /// The cell takes a node out in the write that gives its place to another machine,
    /// before the matchmakers of the journal agreed. The harness adds the record.
    TakesOutTooEarly,
    /// A journal never asks a node to retire, so the cell never takes one out.
    NeverLetsGo,
    /// The cell takes a matchmaker out in the write that gives its place to another
    /// machine, before the journal released it. The harness adds the record.
    TakesOutMatchmakerTooEarly,
    /// A journal never releases a matchmaker that left, so the cell never takes one
    /// out.
    NeverReleases,
    /// A machine deletes the store of a node when the journal asks the node to retire,
    /// before the cell took it out. The harness adds the step.
    DeletesRetiredStores,
    /// The cell creates a journal while too few machines answer. The harness brings
    /// the machine back before it asks: it shows that the judge sees it.
    PlacesTooEarly,
    /// The second client that asks for a name gets the journal of the first one.
    /// The harness sends the request of the first one again.
    SharesNames,
    /// At the end, a new journal that nobody wrote is still declared to the
    /// fault engine.
    LeavesDeclared,
    /// No record of a controller that gives seats lands, and the controller gets
    /// no answer.
    NeverSeats,
    /// The controller of the cell never writes the record that gives the tasks of a
    /// silent machine to other ones.
    NeverReplaces,
    /// The controller of the cell never writes the record that evens out the machines.
    NeverBalances,
    /// The controller of the cell gives no new node and no new matchmaker in place of the
    /// ones of a silent machine. It tries this record again and again, so the tasks of later
    /// journals can stay too.
    GivesNoSpare,
    /// A machine passes over a record of the control journal that it cannot read.
    PassesOverARecord,
    /// A machine never stops a task that keeps nothing on disk, also when another
    /// machine has its place.
    KeepsMovedTasks,
    /// A machine with a store of a replica that moved deletes it at once, also when the new
    /// one does not hold as much.
    DeletesFormerStores,
    /// No record that creates a journal lands, and the controller gets no answer.
    NeverBooks,
    /// Once the faults stopped, no record of a controller lands, and the
    /// controller gets no answer: the cell never heals.
    StopsAfterTheFaults,
    /// The program never gives back control: the seed never ends, and only the
    /// watch of the campaign sees it (`program.rs`).
    NeverEnds,
    /// The controller books a new journal with no spares, one time in two.
    FewSpares,
    /// The controller books a new journal with a member on a machine that lost
    /// its disk.
    BooksLost,
    /// A machine gives for ever the first description of a created journal. The
    /// harness changes what the judge reads: it shows that the judge sees such
    /// an answer.
    OpensOld,
    /// The controller writes no checkpoint of the control journal.
    NeverTruncates,
    /// The controller tries a truncate with no answer again at once, and takes
    /// no request before it lands.
    TruncatesAtOnce,
    /// A machine stops as if its disk had failed, at a random moment.
    StopsWithNoFault,
    /// A machine opens a journal by its name alone, whatever the namespace. The
    /// harness changes the question: it shows that the judge sees such an
    /// answer.
    OpensByNameAlone,
    /// A machine serves a call that names another cell. The harness changes the id of
    /// the call: it shows that the judge sees such an answer. The check itself has the
    /// test `a_machine_and_a_call_for_another_cell_are_refused` of parosd.
    ServesAnyCell,
    /// The state of a machine does not look at the namespace of a journal, and gives the
    /// one that the namespace `default` has. The harness changes the question: the judge
    /// "wall" sees it on the seeds where the stranger asks during the faults, and "one
    /// state" on the other ones.
    ForgetsTheNamespace,
    /// A machine never takes the map of the two cells, so it says that a namespace of the
    /// other cell does not exist. It needs a second cell.
    ForgetsTheMap,
    /// A controller that creates something in a namespace of the other cell. It needs a
    /// second cell.
    CreatesForAnyCell,
    /// A client of a universe that never reads the map again. It needs a second cell.
    KeepsItsMap,
    /// The controller does not look at the owner of a tenant, so a person creates in
    /// the tenant `paros`. The harness changes the tenant of the question: it shows
    /// that the judge sees such an answer. The check itself has its tests in
    /// paros-control.
    ServesAnyOwner,
    /// The client of a person does not look at the owner of a journal, and writes
    /// to one of Paros.
    WritesToAnyOwner,
    /// The operator gives a machine the machines of two cells and not the id of its
    /// own one. An empty machine can then enter the other cell.
    NamesNoCell,
    /// A machine lists the tenants without the last one. The harness changes the
    /// answer: it shows that the judge sees such an answer.
    ListsAnOldState,
    /// The store of one node of the control journal holds another value than
    /// the one that the node voted for.
    StoresAnotherValue,
    /// After the faults stop, a node of a created journal answers a read of its
    /// end without the last record, as if the journal never had it.
    ForgetsARecord,
    /// `cell init` on a formed cell gives the two journals of the cell the id of
    /// each other. The harness changes the plan that it reads.
    InitChangesThePlan,
    /// A machine does not count the writes of its matchmakers. The harness loses the
    /// count, as a store with no wrapper would.
    ForgetsAStore,
    /// One call in a hundred is still there in the numbers after its end.
    KeepsACall,
    /// No machine says that it is the controller.
    HidesTheController,
    /// The numbers never say that a controller waits.
    HidesAWait,
    /// A node that led still leads in the numbers.
    KeepsALead,
    /// `status` gives no load.
    StatusHidesTheLoad,
    /// `status` gives for ever the first load that it saw of a machine.
    StatusKeepsTheLoad,
    /// The controller writes the load of the cell in the control journal. The harness
    /// creates tenants in the place of these records: it shows that the judge sees
    /// them.
    WritesTheLoad,
    /// A machine gives its load over the time of two windows.
    LoadOfTwoWindows,
    /// A machine gives a zero for a CPU that it does not know.
    LoadSaysZero,
    /// To record a number draws a random value, so the run is another one.
    RecordingDraws,
}

impl Break {
    /// Whether the break changes the disk of a machine before it starts. The
    /// match names each break, so a new one cannot be left out: a break that
    /// does nothing shows nothing about its judge.
    fn changes_the_disk(self) -> bool {
        match self {
            Self::FormatAgain
            | Self::OlderManifest
            | Self::ReplicaFormatsAgain
            | Self::LosesManifest
            | Self::LosesStore => true,
            Self::StopsReading
            | Self::NoDiskless
            | Self::WaitsForSeat
            | Self::TwoProxyLeaders
            | Self::TwoReplicas
            | Self::PastTheEdge
            | Self::InitTrustsMachines
            | Self::InitTrustsPlan
            | Self::MatchmakersStay
            | Self::OpensOld
            | Self::RetiresNodes
            | Self::LeadsWithoutTerm
            | Self::LeadsLate
            | Self::LeadsWithNoBeat
            | Self::StopsOnRefusal
            | Self::NewIdOnRepeat
            | Self::NeverSilent
            | Self::HealthTrustsAddress
            | Self::HealthHidesTask
            | Self::StatusTrustsSilence
            | Self::StatusTrustsAddress
            | Self::StatusKeepsController
            | Self::StatusKeepsMembers
            | Self::StatusForgetsLostTasks
            | Self::StatusForgetsRoles
            | Self::StatusKeepsLostSpares
            | Self::StatusKeepsRecords
            | Self::StatusMiscountsRecords
            | Self::StatusMistakesTheWriter
            | Self::StatusMistakesTheWait
            | Self::StatusForgetsTheTime
            | Self::StatusMistakesTheCell
            | Self::StatusForgetsAnotherCell
            | Self::StatusMixesNamespaces
            | Self::StatusHasNoLimit
            | Self::ChainKeepsItsEnd
            | Self::ChainTrustsSilence
            | Self::AppendsAgain
            | Self::ClaimsWithOneId
            | Self::ForgetsTheClaim
            | Self::RegistersUnasked
            | Self::TakesAgainAtOnce
            | Self::NeverSettles
            | Self::NeverResigns
            | Self::TwoRecords
            | Self::TakesOutTooEarly
            | Self::NeverLetsGo
            | Self::TakesOutMatchmakerTooEarly
            | Self::NeverReleases
            | Self::DeletesRetiredStores
            | Self::SharesNames
            | Self::PlacesTooEarly
            | Self::LeavesDeclared
            | Self::NeverSeats
            | Self::NeverReplaces
            | Self::NeverBalances
            | Self::GivesNoSpare
            | Self::KeepsMovedTasks
            | Self::DeletesFormerStores
            | Self::PassesOverARecord
            | Self::NeverBooks
            | Self::StopsAfterTheFaults
            | Self::NeverEnds
            | Self::FewSpares
            | Self::BooksLost
            | Self::NeverTruncates
            | Self::TruncatesAtOnce
            | Self::StopsWithNoFault
            | Self::OpensByNameAlone
            | Self::ListsAnOldState
            | Self::ServesAnyCell
            | Self::ForgetsTheNamespace
            | Self::ForgetsTheMap
            | Self::CreatesForAnyCell
            | Self::KeepsItsMap
            | Self::ServesAnyOwner
            | Self::WritesToAnyOwner
            | Self::NamesNoCell
            | Self::StoresAnotherValue
            | Self::ForgetsARecord
            | Self::InitChangesThePlan
            | Self::ForgetsAStore
            | Self::KeepsACall
            | Self::HidesTheController
            | Self::HidesAWait
            | Self::KeepsALead
            | Self::StatusHidesTheLoad
            | Self::StatusKeepsTheLoad
            | Self::WritesTheLoad
            | Self::LoadOfTwoWindows
            | Self::LoadSaysZero
            | Self::RecordingDraws => false,
        }
    }

    /// Changes the disk of the machine of `ctx` before it starts.
    ///
    /// # Errors
    ///
    /// The disk failed.
    ///
    /// # Panics
    ///
    /// When the plan names no machine at the address of `ctx`.
    pub async fn before_start(
        self,
        ctx: &SimContext,
        record: &Record,
        store: JournalConfig,
    ) -> io::Result<()> {
        if !self.changes_the_disk() {
            return Ok(());
        }
        let dir = format!("{DIR}/manifest");
        if self == Self::LosesManifest {
            // The record knows nothing of it: the judge must see it.
            if ctx.random().random_bool(0.3) {
                clear(ctx.storage(), &dir).await?;
                record.count("planted break");
            }
            return Ok(());
        }
        if self == Self::LosesStore {
            let tasks = format!("{DIR}/tasks");
            if !ctx.storage().exists(&tasks).await? || !ctx.random().random_bool(0.3) {
                return Ok(());
            }
            for store in ctx.storage().list_dir(&tasks).await? {
                if store.contains("-matchmaker-") {
                    clear(ctx.storage(), &format!("{tasks}/{store}")).await?;
                    record.count("planted break");
                }
            }
            return Ok(());
        }
        // A kill can stop the change in the middle: the next start ends it.
        let entries = match record.planting(ctx) {
            Some(entries) => entries,
            None => match self.change(ctx, &dir, record, store.clone()).await? {
                Some(entries) => entries,
                None => return Ok(()),
            },
        };
        record.plants(ctx, Some(entries.clone()));
        write(ctx, &dir, store, &entries).await?;
        record.plants(ctx, None);
        record.count("planted break");
        Ok(())
    }

    /// What the manifest in `dir` becomes, if this start breaks it.
    async fn change(
        self,
        ctx: &SimContext,
        dir: &str,
        record: &Record,
        store: JournalConfig,
    ) -> io::Result<Option<Vec<Vec<u8>>>> {
        let open = EntryList::open(ctx.storage().clone(), dir, store).await;
        let kept = match open {
            Ok(kept) => kept,
            Err(error) if paros_journal_moonpool::storage::is_damage(&error) => None,
            Err(error) => return Err(error),
        };
        Ok(match (self, kept) {
            (Self::FormatAgain, None) => record.plan().map(|plan| {
                let me = socket(ctx.my_ip());
                let id = plan.machines().iter().find(|(_, at)| **at == me);
                let (machine, _) = id.expect("the plan names every machine");
                let new = Entry::New {
                    machine: *machine,
                    socket: me,
                };
                vec![new.to_bytes(), Entry::Plan(Box::new(plan)).to_bytes()]
            }),
            (Self::OlderManifest, Some(list)) => {
                // The last store is the one of a matchmaker.
                let nodes_only = ctx.random().random_bool(0.5);
                let is_store = |bytes: &Vec<u8>| match Entry::from_bytes(bytes) {
                    Some(Entry::Formatted { role, .. }) => match role {
                        Role::Node(_) => true,
                        Role::Matchmaker(_) => !nodes_only,
                        _ => false,
                    },
                    _ => false,
                };
                let entries = list.entries();
                let end = entries.iter().rposition(is_store);
                // The replicas have their own break.
                end.map(|end| {
                    let later = entries[end..].iter().filter(|bytes| is_replica(bytes));
                    entries[..end].iter().chain(later).cloned().collect()
                })
            }
            (Self::ReplicaFormatsAgain, Some(list)) => {
                let entries = list.entries();
                let kept = entries.iter().filter(|bytes| !is_replica(bytes));
                let kept: Vec<_> = kept.cloned().collect();
                (kept.len() < entries.len()).then_some(kept)
            }
            _ => None,
        })
    }
}

/// Whether an entry of the manifest says that the store of a replica is
/// formatted.
fn is_replica(bytes: &[u8]) -> bool {
    matches!(
        Entry::from_bytes(bytes),
        Some(Entry::Formatted {
            role: Role::Replica(_),
            ..
        })
    )
}

/// Writes a new list of `entries` in `dir`.
async fn write(
    ctx: &SimContext,
    dir: &str,
    config: JournalConfig,
    entries: &[Vec<u8>],
) -> io::Result<()> {
    let storage = ctx.storage().clone();
    let mut list = EntryList::format(storage, dir, config, entries[0].clone()).await?;
    for entry in &entries[1..] {
        list.append(entry.clone()).await?;
    }
    Ok(())
}

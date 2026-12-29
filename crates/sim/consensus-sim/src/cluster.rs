//! The cluster: `ColocatedNode`s, proxy leaders and replicas of one journal,
//! under a [`moonpool_walk`] random walk.
//!
//! The walk owns the network: every message in flight is an [`Envelope`],
//! delivered in any order, dropped, or duplicated. The cluster owns the
//! parties, their disks
//! ([`MemStorage`](paros_consensus::contract::mem_storage::MemStorage)) and
//! the driver loop that a real deployment runs around each state machine:
//!
//! 1. take the `Ready` batch and release it with `advance`;
//! 2. persist its writes to the disk, in order;
//! 3. send its messages, after the writes are durable;
//! 4. ack what it applied, and answer the reads it served;
//! 5. release the next bounded continuation (`advance_recovery`).
//!
//! A node may crash before step 2, inside it (the disk keeps the records of
//! the batch without its scalars) or between steps 2 and 3, and restarts
//! from exactly what its disk holds. A proxy has no disk and restarts
//! empty. A replica restarts from its disk.
//!
//! The oracles ([`crate::oracle`]) are fed at the seams: each write that
//! reaches a disk, each message that leaves a party, each slot a party
//! applies, each read it answers. They share no code with the core.

mod control;
mod cut_off;
mod disk;
mod dropped;
mod faults;
mod flavor;
mod former;
mod handover;
mod lost_member;
mod old_leader;
mod readers;
mod removed;
mod retire;
mod seats;
mod silent;
mod sites;
mod slow_links;
mod steady;
pub mod trace;
mod window;
mod writers;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use paros_consensus::types::fnv1a;

use moonpool_walk::{Cx, Model, Phase, sometimes};
use paros_consensus::Storage as _;
use paros_consensus::batcher::Unbatcher;
use paros_consensus::contract::ResultBatch;
use paros_consensus::contract::mem_storage::MemStorage;
use paros_consensus::contract::message::Audience;
use paros_consensus::contract::write::{AcceptorWrite, MustSync};
use paros_consensus::journal::{
    ClientId, Command, Control, Entry, JournalView, LeaderUuid, Op, Outcome, Request, RequestId,
    Seq, command_fingerprint,
};
use paros_consensus::matchmaker::{
    GcAck, GcRequest, MatchReply, MatchRequest, ReconfigureReply, ReconfigureRequest, ToMatchmaker,
};
use paros_consensus::membership::{
    AcceptorConfig, MatchmakerGeneration, MatchmakerId, ProxyId, QuorumSystem, ReplicaId,
};
use paros_consensus::node::{Delegation, ProposeResult, ReconfigureRefusal, ReconfigureResult};
use paros_consensus::reader::Reader;
use paros_consensus::replica::Committed;
use paros_consensus::{
    Ballot, ColocatedNode, Config, Message, NodeId, ProxyLeader, ReplicaNode, Slot, Value, WriteOp,
};

use crate::cluster::disk::{Disk, Kept};
use crate::cluster::sites::{MatchmakerSite, NodeSite, ProxySite, ReplicaSite};
use crate::oracle::ledger::{GC_HELD, Ledger};
use crate::oracle::quorum::Phase2Rule;
use crate::oracle::reads::Reads;
use crate::oracle::retired::Retired;
use crate::oracle::seats::Seats;

pub use cut_off::READ_PAST_REFUSAL;
pub use flavor::{Clients, Flavor, Mutant, SEEDS, Steer};
pub use lost_member::{COLUMN_SERVES, GRID_ADVANCES, NO_LOST_COLUMN, STEADY_GRID};
pub use readers::READ_ANSWERED;
pub use removed::REMOVED_LEADER_ENDS;
pub use silent::{READ_PAST_SILENCE, ROW_SERVES};
pub use steady::{PROXY_SERVES, STEADY_LEADER, WRITES_ADVANCE};
pub use trace::{ClusterEvent, Cmd, Rule, Spec, TAUGHT, handover_labels, log_labels};
pub use writers::WRITER_ANSWERED;

/// The coverage sites of the cluster. A walk names the ones its flavor must
/// reach with [`moonpool_walk::Walk::expect_sometimes`].
pub mod reach {
    /// The fresh controller ordered a reconfiguration.
    pub const CONTROL_RECONFIGURE: &str = "cluster: the fresh controller ordered a reconfiguration";
    /// The fresh controller ordered a retirement.
    pub const CONTROL_RETIRE: &str = "cluster: the fresh controller ordered a retirement";
    /// The stale controller gave an order.
    pub const CONTROL_STALE_ORDER: &str = "cluster: the stale controller gave an order";
    /// A leader started a reconfiguration that a controller ordered.
    pub const CONTROL_STARTED: &str = "cluster: a leader started a controller's reconfiguration";
    /// A leader rebooted in the move a controller ordered.
    pub const ORDERED_RESTART: &str = "cluster: a leader rebooted in the move it was ordered";
    /// A follower stored the order that a leader moves on.
    pub const ORDERED_FOLLOWER: &str = "cluster: a follower stored a controller's order";
    /// A node with no leader replaced its campaign configuration with the
    /// registered one that a controller gave it (rule 1b).
    pub const CONTROL_ADOPTED: &str = "cluster: a node adopted a controller's registration";
    /// A node retired on a controller's order.
    pub const CONTROL_RETIRED: &str = "cluster: a node retired on a controller's order";
    /// A node retired at its driver once the matchmakers checked it, with no
    /// further order of a controller.
    pub const CONTROL_RETIRED_CHECKED: &str = "cluster: a checked node retired at its own driver";
    /// The fresh controller ordered the replacement of a silent member
    /// while a node outside the configuration waited for the matchmakers'
    /// check of its retirement (#1589 (a retirement check that never ends
    /// hides a silent member)).
    pub const CONTROL_HEAL_PAST_RETIRE: &str =
        "cluster: a member replaced while a retirement waited";
    /// The fresh controller replaced several silent members in one move
    /// (#1868 (grids in the journal)).
    pub const CONTROL_HEAL_SEVERAL: &str = "cluster: a controller replaced two members at once";
    /// A durable quorum chose a slot.
    pub const CHOSEN: &str = "cluster: a durable quorum chose a slot";
    /// A second leadership was elected after the first.
    pub const NEW_LEADER: &str = "cluster: a node won an election above an earlier leader";
    /// A node crashed with a batch it had not persisted.
    pub const CRASH_BEFORE_PERSIST: &str = "cluster: a node crashed before its batch was durable";
    /// A node crashed after its batch was durable, before it sent it.
    pub const CRASH_BEFORE_SEND: &str = "cluster: a node crashed between persist and send";
    /// A crash inside a write kept a vote and lost a scalar of its batch.
    pub const TORN_VOTE: &str = "cluster: a crash kept a vote, not the scalars beside it";
    /// A crash inside an fsync kept the learned records that waited for it, and
    /// lost their chosen index.
    pub const TORN_LEARN: &str = "cluster: a crash kept a learned record, not its chosen index";
    /// A crash inside a write kept a sealed state and lost a scalar of its
    /// batch.
    pub const TORN_SEAL: &str = "cluster: a crash kept a sealed state, not the scalars beside it";
    /// [`TORN_LEARN`], or a crash inside another write, at a replica.
    pub const REPLICA_TORN: &str = "cluster: a replica's crash kept records, not their scalars";
    /// A node restarted from a disk that held a promise.
    pub const REBOOT: &str = "cluster: a node restarted from a disk with a promise";
    /// A party applied a write that the journal accepted.
    pub const WRITE_APPLIED: &str = "cluster: a party applied an accepted write";
    /// A journal changed its leader uuid.
    pub const SET_LEADER: &str = "cluster: a SetLeader was applied";
    /// A node compacted its log below a decided `Truncate`.
    pub const COMPACTED: &str = "cluster: a node's disk dropped a truncated prefix";
    /// A node jumped to a peer's trim point.
    pub const TRIM_JUMP: &str = "cluster: a node jumped to a trim point";
    /// A proxy leader committed a slot.
    pub const PROXY_COMMIT: &str = "cluster: a proxy leader committed a slot";
    /// A proxy leader got a delegation of a round it holds pending: a
    /// duplicate the network made.
    pub const PROXY_DUPLICATE: &str = "cluster: a proxy leader ignored a duplicate delegation";
    /// A proxy leader ignored a delegation (a decided round, a slot below
    /// its watermark).
    pub const PROXY_IGNORED: &str = "cluster: a proxy leader ignored a delegation";
    /// A proxy leader forgot rounds below a watermark or of a lower ballot.
    pub const PROXY_FORGOTTEN: &str =
        "cluster: a proxy forgot rounds below a watermark or a ballot";
    /// A proxy crashed with rounds open.
    pub const PROXY_CRASH: &str = "cluster: a proxy crashed with rounds open";
    /// The leadership lasted while a proxy leader was too slow for a round.
    pub const PROXY_TOO_SLOW: &str = "cluster: a leader lasted beside a proxy leader too slow";
    /// A leader handed a proxy leader that is cut from the acceptors the slot of
    /// another one, because its answers come first.
    pub const PROXY_FIRST: &str = "cluster: a proxy leader that is cut off took another's slot";
    /// The writes went on past a proxy leader that is cut from the acceptors.
    pub const PROXY_CUT: &str = "cluster: the writes went on past a proxy leader that is cut off";
    /// A proxy leader that came back after the faults ran a round.
    pub const PROXY_SERVES_AGAIN: &str = "cluster: a proxy leader that came back ran a round";
    /// A leadership lasted past a member of a grid that stayed down
    /// (`cluster/lost_member.rs`).
    pub const MEMBER_DOWN: &str = "cluster: a leadership lasted past a member that is down";
    /// A leadership lasted past a member that stayed down while a member of the
    /// other column was slow.
    pub const MEMBER_DOWN_AND_SLOW: &str =
        "cluster: a leadership lasted past a down and a slow member";
    /// A leadership lasted past a member that gets each message later than half
    /// of the longest election timeout.
    pub const MEMBER_TOO_SLOW: &str = "cluster: a leadership lasted past a member that is too slow";
    /// The writes went on past a member that answers the leader and that no proxy
    /// leader reaches.
    pub const MEMBER_CUT: &str = "cluster: the writes went on past a member that is cut off";
    /// The column of a member that came back got a slot.
    pub const COLUMN_SERVES_AGAIN: &str =
        "cluster: the column of a member that came back got a slot";
    /// A replica applied a slot.
    pub const REPLICA_APPLIED: &str = "cluster: a replica applied a slot";
    /// A leaderless read was answered at an acceptor.
    pub const NODE_READ: &str = "cluster: a node answered a leaderless read";
    /// A leaderless read was answered at a replica.
    pub const REPLICA_READ: &str = "cluster: a replica answered a leaderless read";
    /// The answers whose fence is above a round's basis left no quorum, and
    /// the reader read again (#1228 (stale read by a lagging
    /// reader)).
    pub const READ_SUPERSEDED: &str =
        "cluster: a reader saw an answer above its basis and read again";
    /// A read was answered after a cut-off node refused a round
    /// (`cluster/cut_off.rs`).
    pub const CUT_OFF_READ: &str = "cluster: a read was answered past a cut-off node";
    /// A read waited on the row of a silent node, before its reader knew
    /// (`cluster/silent.rs`).
    pub const SILENT_ROW_ASKED: &str = "cluster: a read waited on the row of a silent node";
    /// Every reader read past a silent node on the basis of a leader that came in
    /// the silence (`cluster/silent.rs`).
    pub const SILENT_NEW_LEADER: &str = "cluster: the reads go past a silent node at a new leader";
    /// The row of a node that was silent and came back served every reader
    /// (`cluster/silent.rs`).
    pub const SILENT_ROW_SERVES: &str = "cluster: the row of a node that came back serves again";
    /// A leader that its own reconfiguration removed refused a write, then
    /// ended its leadership (`cluster/removed.rs`).
    pub const REMOVED_LEADER: &str = "cluster: a removed leader refused a write, then resigned";
    /// A removed leader whose rounds got no vote ended its leadership some
    /// ticks after its move settled (`cluster/removed.rs`).
    pub const STARVED_LEADER: &str = "cluster: a removed leader with a stalled log resigned";
    /// A reader opened a read on a row of its basis of which no member
    /// promised the later ballot that a node holds: only the seal of that
    /// row keeps the read from missing what the later leadership chose.
    /// Judged when the read opens; a read that waits for its flush goes
    /// out on the reader's basis at that time.
    pub const UNWARNED_ROW: &str = "cluster: a reader asked a row that missed a later ballot";
    /// A replica on a newer basis refused a read, and its reader learned
    /// that basis.
    pub const READ_REFUSED: &str = "cluster: a replica refused a read on an older basis";
    /// A leader started a reconfiguration.
    pub const RECONFIGURED: &str = "cluster: a leader started a reconfiguration";
    /// A slot was chosen under a configuration a reconfiguration named.
    pub const CHOSEN_RECONFIGURED: &str = "cluster: a slot was chosen after a reconfiguration";
    /// A matchmaker applied a GC request.
    pub const GC_ACKED: &str = "cluster: a matchmaker raised its GC watermark";
    /// A round ran on a grid column the driver named.
    pub const NAMED_COLUMN: &str = "cluster: a round ran on a column the driver named";
    /// A write was accepted after a write of the same leader uuid was
    /// refused at the wrong position.
    pub const WRITE_AFTER_GAP: &str =
        "cluster: a write was accepted after a write at a wrong position";
    /// A retried write was acknowledged from the log.
    pub const DUPLICATE: &str = "cluster: a retried write was acknowledged as a duplicate";
    /// A write under a superseded leader uuid was refused.
    pub const FENCED: &str = "cluster: a superseded writer's write was refused";
    /// A `Truncate` raised `first_seq`.
    pub const TRUNCATE_MOVED: &str = "cluster: a truncate raised first_seq";
    /// A crash lost a write that no fsync covered. Only a chosen-index
    /// write in a batch of its own leaves such a write; `node_weight` picks a
    /// node with one first, and `drain_node` crashes a node in that window
    /// at `CRASH_ODDS_DENSE`.
    pub const LOST_UNSYNCED: &str = "cluster: a crash lost a write no fsync covered";
    /// The batch of a win went to the disk before learned writes that waited.
    pub const WIN_PASSED: &str = "cluster: a win passed learned writes that wait for an fsync";
    /// A replica's crash lost a learned record that no fsync covered.
    pub const REPLICA_LOST_UNSYNCED: &str =
        "cluster: a replica's crash lost a write no fsync covered";
    /// A node campaigned while a leader stood.
    pub const USURPED: &str = "cluster: a node campaigned while a leader stood";
    /// A leader missed a message that would depose it.
    pub const DEAF_LEADER: &str = "cluster: a leader missed a message that would depose it";
    /// A leader opened a new round on a stalled log (`node/recover.rs`).
    pub const RECOVER_ROUND: &str = "cluster: a leader opened a new round on a stalled log";
    /// The clocks of a node stood still, because data moved on its links.
    pub const CLOCKS_STOOD: &str = "cluster: the clocks of a node stood still while data moved";
    /// The clocks of a node went on while data moved: its links carried their
    /// share.
    pub const CLOCKS_PASSED: &str = "cluster: the clocks of a node went on while data moved";
    /// A client sent a write again at a position it wrote before.
    pub const RETRY: &str = "cluster: a client retried a write";
    /// A client sent one of its requests again, with the same id.
    pub const RESENT: &str = "cluster: a client sent a request again";
    /// A slot held several requests.
    pub const BATCH: &str = "cluster: a slot held several requests";
    /// The client table answered a request from its last run.
    pub const REPEAT: &str = "cluster: the client table answered a copy of a request";
    /// The client table dropped an older request of a client.
    pub const STALE: &str = "cluster: the client table dropped an older request";
    /// A party answered a client.
    pub const REPLIED: &str = "cluster: a party answered a client";
    /// The replica of a slot, in a replica tier, answered a client.
    pub const REPLICA_REPLIED: &str = "cluster: the replica of a slot answered a client";
    /// A replica answered a copy of a request in a slot of another replier.
    pub const REPLICA_REPLIED_COPY: &str = "cluster: a replica answered a copy in another's slot";
    /// A replica lost its disk.
    pub const REPLICA_WIPED: &str = "cluster: a replica lost its disk";
    /// The place of a replica moved, and the old store runs beside the new one.
    pub const REPLICA_MOVED: &str = "cluster: a replica moved, and its former store stays";
    /// The new replica holds all that the former store held.
    pub const FORMER_GONE: &str = "cluster: a former store goes, the new one holds as much";
    /// A leader heard less from a replica seated again than its lost store
    /// reported.
    pub const SEATED_REPORTS_LESS: &str = "cluster: a replica seated again reported less";
    /// The answer of a replica seated again was lost on its way to a leader
    /// that heard its lost store at an earlier ballot.
    pub const SEATED_UNHEARD: &str = "cluster: a new ballot missed a seated replica's answer";
    /// A leader asked for GC while a replica that had passed the fence before
    /// it lost its disk was behind it again.
    pub const GC_PAST_A_LOSS: &str = "cluster: a leader asked for GC past a lost replica store";
    /// A result batch named an unbatcher after the first: the turn moved.
    pub const LATER_UNBATCHER: &str = "cluster: a result batch went to a later unbatcher";
    /// A disk lost the value of a chosen record.
    pub const ROT_CHOSEN: &str = "cluster: a disk rotted a chosen record";
    /// A disk lost the value of a learned record.
    pub const ROT_LEARNED: &str = "cluster: a disk rotted a learned record";
    /// A disk lost the value of a record that a peer already trimmed and
    /// that a third node lacks.
    pub const ROT_SPLIT_FLOOR: &str = "cluster: a disk rotted a record below a peer's floor";
    /// A scrub found a rotted record and wrote it again.
    pub const SCRUBBED: &str = "cluster: a scrub wrote a rotted record again";
    /// The operator retired a node.
    pub const RETIRED: &str = "cluster: the operator retired a node";
    /// A second controller asked the retirement check of a node that a
    /// reconfiguration of the first names.
    pub const SECOND_CONTROLLER: &str = "cluster: a second controller checked a named node";
    /// What a spare or a node that joined would learn was lost ([`super::Steer::SlowLearners`]).
    pub const SLOW_LEARNER: &str = "cluster: a node that joined lost what it would learn";
    /// Beats that queued for a slow learner reached it in one batch ([`super::Steer::SlowLearners`]).
    pub const QUEUED_BEATS: &str = "cluster: queued beats reached a slow learner in one batch";
    /// A deposed leader beat on while the later configuration, whose GC
    /// floor was effective, chose slots ([`super::Steer::OldLeader`]).
    pub const OLD_SIDE: &str = "cluster: an old leader beats on after a later GC floor";
    /// A driver read an old learned record back for a party that waited.
    pub const RECALLED: &str = "cluster: a party gets an old record from its disk";
    /// A driver was late with the old records that a party waited for.
    pub const RECALL_LATE: &str = "cluster: a party waits for its slow disk";
    /// The old record that a node waited for was damaged.
    pub const RECALL_DAMAGED: &str = "cluster: an old record is damaged";
    /// A leader misses more than one slot that its replicas hold, once the
    /// faults stopped ([`super::Steer::BehindReplicas`]).
    pub const BEHIND_REPLICAS: &str = "cluster: a leader is behind its replicas in the calm";
    /// A member with a vote above its chosen prefix rebooted as the
    /// operator moved the journal.
    pub const VOTER_REBOOTED: &str = "cluster: a member with an open vote rebooted in a move";
    /// A node admitted a late node to its pool.
    pub const ADMITTED: &str = "cluster: a node admitted a late node to its pool";
    /// A replica admitted a late node to its pool.
    pub const REPLICA_ADMITTED: &str = "cluster: a replica admitted a late node to its pool";
    /// A node admitted a late matchmaker to its matchmaker pool.
    pub const MATCHMAKER_ADMITTED: &str = "cluster: a node admitted a late matchmaker";
    /// A handover chose a new matchmaker set.
    pub const HANDED_OVER: &str = "cluster: a handover chose a new matchmaker set";
    /// A matchmaker that a retirement check waits for stopped, and stays
    /// down while a handover replaces it ([`Steer::HeldCheck`]).
    pub const CHECK_HELD: &str = "cluster: a matchmaker that a check waits for stays down";
    /// A leader that heard refusals for a retired node moved the journal onto
    /// that node once a handover dropped the records.
    pub const FREED_SPARE: &str = "cluster: a leader moved onto a spare that a handover freed";
    /// A matchmaker lost its disk, and booted inactive.
    pub const MATCHMAKER_WIPED: &str = "cluster: a wiped matchmaker booted inactive";
    /// A matchmaker that served a later generation lost its disk.
    pub const MATCHMAKER_WIPED_LATER: &str =
        "cluster: a matchmaker of a later generation lost its disk";
    /// A member of the matchmaker set in force stops when the faults stop,
    /// and stays down until a node is replaced, or no spare node runs.
    pub const MATCHMAKER_HELD: &str = "cluster: a member of the matchmaker set stays down";
    /// An owner started a handover while the other owner ran one.
    pub const OWNERS_AT_ONCE: &str = "cluster: two owners ran a handover at once";
    /// An owner's decree adopted the set of another owner.
    pub const OWNER_SUPERSEDED: &str = "cluster: an owner's decree chose another owner's set";
    /// An owner finished a stopped set with a spare in place of a member.
    pub const OWNER_FINISH_WITH_SPARE: &str =
        "cluster: an owner finished a stopped set with a spare";
    /// An owner told a matchmaker left behind the set in force.
    pub const OWNER_PUBLISHED_BEHIND: &str =
        "cluster: an owner told a matchmaker left behind the set";
    /// An owner handed the set in force over to itself.
    pub const OWNER_SELF_HANDOVER: &str = "cluster: an owner handed the set in force to itself";
    /// An owner crashed while it froze a set.
    pub const OWNER_CRASH_STOPPING: &str = "cluster: an owner crashed while it froze a set";
    /// An owner crashed while it handed out a bootstrap.
    pub const OWNER_CRASH_BOOTSTRAPPING: &str = "cluster: an owner crashed in the bootstrap";
    /// An owner crashed while its decree ran.
    pub const OWNER_CRASH_DECIDING: &str = "cluster: an owner crashed while its decree ran";
    /// An owner crashed while it published a chosen set.
    pub const OWNER_CRASH_PUBLISHING: &str = "cluster: an owner crashed while it published";
    /// One of many writers sent its request again to a
    /// leader it had not sent it to.
    pub const MULTI_RESENT_ELSEWHERE: &str =
        "cluster: a writer sent a request again to another leader";
    /// One of many writers got the answer of a request it
    /// sent more than once.
    pub const MULTI_ANSWERED_AFTER_RESEND: &str =
        "cluster: a writer got the answer of a re-sent request";
    /// The client table answered a copy of an accepted write of many writers.
    pub const MULTI_COPY_ANSWERED: &str =
        "cluster: the table answered a copy of one of many writers";
    /// A truncate of one writer cut records of another writer.
    pub const MULTI_CUT_OTHER: &str = "cluster: a writer's truncate cut another writer's records";
    /// A write under no leader was refused, because a writer led.
    pub const MULTI_SHUT_OUT: &str = "cluster: a write under no leader was refused by a claim";
    /// A write under a uuid that led was refused, because its writer released
    /// the journal or lost it, and nobody leads.
    pub const MULTI_LATE_WRITE_REFUSED: &str =
        "cluster: a late fenced write was refused with no leader";
    /// A writer released the journal, so anyone may write.
    pub const MULTI_RELEASED: &str = "cluster: a writer released the journal";
    /// A claim of a journal with no leader won, above the slot of a release.
    pub const MULTI_CLAIMED_AGAIN: &str = "cluster: a claim won after a release";
    /// A writer that led sent its accepted write again after the release,
    /// and the log answered it.
    pub const MULTI_FOUND_AFTER_RELEASE: &str = "cluster: a retry found its write after a release";
    /// The table stopped a copy of a claim that would win again: its uuid led
    /// before, and its `old` was in force.
    pub const MULTI_OLD_CLAIM_STOPPED: &str = "cluster: the table stopped a copy of an old claim";
    /// One slot accepted the writes of two of many writers.
    pub const MULTI_TWO_WRITERS: &str = "cluster: one slot accepted the writes of two writers";
    /// An owner starved one member of the bootstrap, then crashed at the
    /// chosen set (in a `StarvedMember` walk, once the other members serve
    /// it).
    pub const OWNER_CRASH_STARVED: &str =
        "cluster: an owner starved a member, then crashed at the choice";
}

/// How long a node waits for its leader, in ticks: drawn per election.
const TIMEOUT_MIN: u64 = 3;
const TIMEOUT_SPREAD: u64 = 6;
/// One crash in this many drains between a persist and its send (when the
/// persist left no write unsynced), and, in half of the seeds, before the
/// persist.
const CRASH_ODDS: u64 = 150;
/// The other half of the seeds draws the odds of a crash before the persist
/// from this up to, not including, [`CRASH_ODDS_DENSE_MAX`] (swarm). A walk has only a few
/// hundred write batches in its chaos, so at 1 in 150 alone no crash before
/// a durable batch happens in about 1 walk in 8. A node that crashes reboots
/// on its durable state, so the denser crashes stay inside the contract of
/// the core. A crash between a persist and its send is dense only while the
/// persist left writes no fsync covers; otherwise it keeps [`CRASH_ODDS`],
/// because dense crashes there take the open rounds of the proxy leaders
/// away before a new leader supersedes them.
const CRASH_ODDS_DENSE: u64 = 5;
/// One past the sparsest odds of a dense seed.
const CRASH_ODDS_DENSE_MAX: u64 = 40;

/// The campaigns that a node loses in a long cut
/// ([`Cluster::held_back_campaigns`]): each one raises its round, and nobody
/// hears it. More than a leader that hears nothing of them passes in a walk.
const LOST_CAMPAIGNS: u64 = 100;

/// The odds of the crashes of a driver, drawn per seed (swarm).
#[derive(Clone, Copy)]
struct CrashOdds {
    /// One crash before a persist in this many drains. Half of the walks crash
    /// more often.
    before: u64,
    /// Crashes also come inside a persist, after the records of the batch and
    /// before its scalars: in half of the walks ([`Cluster::draw_tear`]).
    inside: bool,
}

impl CrashOdds {
    fn draw(cx: &mut Cx<'_, Cluster>) -> Self {
        let before = if cx.rng().chance(1, 2) {
            CRASH_ODDS
        } else {
            CRASH_ODDS_DENSE + cx.rng().below(CRASH_ODDS_DENSE_MAX - CRASH_ODDS_DENSE)
        };
        let inside = cx.rng().chance(1, 2);
        Self { before, inside }
    }
}

/// The crashes that hit one batch of a driver.
#[derive(Clone, Copy)]
struct Crashes {
    /// Nothing of the batch is on the disk.
    before: bool,
    /// The batch is durable, and none of its messages left.
    between: bool,
}

/// What the chaos does to the `Accepted`s bound for a proxy
/// leader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProxyAnswers {
    /// The network delivers them as it delivers any message.
    Delivered,
    /// The network loses every one of them whose slot is `2` or `3` modulo
    /// `4` until `calm` ([`Steer::StalledProxyRounds`]). Each proxy gets
    /// slots of both halves (a new round moves a slot from proxy to
    /// proxy), so it still decides rounds in the chaos. A lost message is a
    /// fault the contract allows: the leader heals each stalled slot by a
    /// new round (`node/recover.rs`), and the proxies keep the pending
    /// rounds of the old ballots until a later ballot or a watermark passes
    /// them. A node that does not lead misses each `Commit` and each
    /// catch-up page until `calm`, so a new leader starts below the
    /// watermark that the leader before it taught a proxy, and learns the
    /// slots below it from a peer while its own rounds for them stall.
    Lost,
}

impl ProxyAnswers {
    /// What the chaos of a walk with `steer` does.
    fn of(steer: Steer) -> Self {
        match steer {
            Steer::StalledProxyRounds => Self::Lost,
            _ => Self::Delivered,
        }
    }
}

/// The most beats that wait for a slow learner ([`Cluster::queues_a_beat`]).
const QUEUED_BEATS: usize = 8;

/// A party drains at most this many batches in a row.
const DRAIN_LIMIT: usize = 64;
/// The ticks for which a node that joined learns nothing
/// ([`Steer::SlowLearners`]): enough for a GC floor, a check by every
/// matchmaker and a retirement.
const SLOW_LEARN_TICKS: u64 = 60;
/// The first replica's id; replicas are never acceptors.
const REPLICA_BASE: u64 = 100;
/// The client that writes the journal.
const WRITER: ClientId = ClientId(1);
/// The client that claims the journal (`SetLeader`). Truncates have no
/// client: their proposer answers them from the walk.
const CLAIMER: ClientId = ClientId(2);

/// A proxy leader forgets each open round below its watermark once the leader
/// of its highest ballot reaches that watermark.
pub const PROXY_FORGETS: &str = "a proxy forgets a round its leader knows chosen";

/// Oracle: the replica of a slot answers its clients, and every other
/// replica of the tier answers the copies in it (frankenpaxos
/// `Replica.executeCommand`); or, when the deployment has no replica tier,
/// the node that leads answers. In a tier the oracle computes the replier
/// (`slot % replicas`) and the replies of each slot a replica applied, from
/// the outcomes that [`JOURNAL_FOLD`](crate::oracle::journal::JOURNAL_FOLD)
/// judges. With no tier it reads the
/// node's role, as the walk sees it at its drains: a node that led at this
/// drain or the one before may answer, since the results of one drain may
/// come from steps on both sides of a change of role; a node that led at
/// both answers every slot it applied, as a replica does.
pub const REPLIER: &str = "the replica of a slot answers its clients";

/// Who sent a result batch.
#[derive(Clone, Copy, Debug)]
enum Answerer {
    /// A node of the pool, beside no replica tier, and whether it led at
    /// this drain or the one before it.
    Node(NodeId, bool),
    /// The replica of this rank in the tier.
    Replica(ReplicaId),
}

/// The replies that a party owes for a slot it applied ([`REPLIER`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Owes {
    /// The slot's replier, or the leader with no tier: one for each request
    /// that did not come stale.
    Every,
    /// Another replica of the tier: one for each copy of a request that ran.
    Copies,
}

/// The rank of replica `id` in the replica tier (`ReplicaId`).
pub(super) fn replica_rank(id: NodeId) -> ReplicaId {
    ReplicaId(id.0 - REPLICA_BASE)
}
/// The client keeps this many of its last writes, to retry one.
const RETRY_WINDOW: usize = 8;

/// A party of the cluster: what the walk crashes and restarts, and what a
/// message is addressed to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Party {
    /// An acceptor and its colocated proposer and replica.
    Node(NodeId),
    /// A proxy leader.
    Proxy(ProxyId),
    /// A replica, by its node id.
    Replica(NodeId),
    /// A matchmaker.
    Matchmaker(MatchmakerId),
    /// An owner of the matchmaker set, by its index
    /// (`cluster/handover.rs`).
    Owner(u64),
}

/// A message in flight.
#[derive(Clone, Debug)]
pub struct Envelope {
    /// Where it goes.
    pub to: Party,
    /// What it says.
    pub msg: Wire,
}

/// What a message says: a Paxos message, or one of the matchmaking
/// exchanges a node has with a matchmaker.
#[derive(Clone, Debug)]
pub enum Wire {
    /// A message between nodes, proxies and replicas.
    Paxos(Message),
    /// The former store of a replica's place holds every slot below this one,
    /// to the new replica.
    FormerHolds(Slot),
    /// The new replica's request, to the former store of its place.
    AskFormer(Message),
    /// A candidate's registration (or a probe), to a matchmaker.
    Match(MatchRequest),
    /// A matchmaker's answer, to the node that asked.
    MatchReply(MatchReply),
    /// A leader's garbage-collection request, to a matchmaker.
    Gc(GcRequest),
    /// A matchmaker's answer to it.
    GcAck(GcAck),
    /// A handover's request, to a matchmaker.
    Reconfigure(ReconfigureRequest),
    /// A matchmaker's answer to it, to the node whose reconfigurer asked.
    ReconfigureReply(ReconfigureReply),
}

/// The cluster's own moves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    /// Every party's clock moves one tick: beats, elections, re-sends.
    Tick,
    /// A client writes at a leader.
    Propose,
    /// A client claims the journal (`SetLeader`).
    Claim,
    /// A client truncates the journal.
    Truncate,
    /// A client starts a leaderless read.
    Read,
    /// A leader steps down.
    StepDown,
    /// A leader moves the journal to another acceptor configuration.
    Reconfigure,
    /// A disk loses the value of one record and keeps its identity; a
    /// scrub may find it while the node runs.
    Rot,
    /// The operator retires a node the effective GC floor released.
    Retire,
    /// A node admits a late node to its pool.
    Admit,
    /// A node replaces the matchmaker set (`MatchmakerReconfigurer`).
    Handover,
    /// A node that does not lead campaigns while a leader stands, as if its
    /// election clock ran out early (`ColocatedNode::campaign`).
    Usurp,
}

const ACTIONS: &[Action] = &[
    Action::Reconfigure,
    Action::Tick,
    Action::Propose,
    Action::Claim,
    Action::Truncate,
    Action::Read,
    Action::StepDown,
    Action::Rot,
    Action::Retire,
    Action::Admit,
    Action::Handover,
    Action::Usurp,
];

/// The cluster under walk. See the module documentation.
pub struct Cluster {
    flavor: Flavor,
    config: AcceptorConfig,
    pool: Vec<NodeId>,
    nodes: Vec<NodeSite>,
    proxies: Vec<ProxySite>,
    replicas: Vec<ReplicaSite>,
    matchmakers: Vec<MatchmakerSite>,
    ledger: Ledger,
    /// The nodes that the matchmakers held retired ([`crate::oracle::retired`]).
    held_retired: Retired,
    /// The stores of the replica tier ([`crate::oracle::seats`]).
    seats: Seats,
    /// What the steer of a [`Steer::SeatedAgain`] walk does now.
    losses: seats::Losses,
    reads: Reads,
    /// The next read token.
    next_ctx: u64,
    /// The client reader beside each node and replica that read, by the
    /// host's address (`cluster/readers.rs`).
    readers: BTreeMap<NodeId, Reader>,
    /// The read of the settle rounds that each host asked last.
    settle_reads: BTreeMap<NodeId, readers::SettleRead>,
    /// The basis on which a refusal stopped each reader
    /// ([`Mutant::RefusalStopsReads`]).
    stopped_readers: BTreeMap<NodeId, Ballot>,
    /// The cut of a [`Steer::CutOffNode`] or a [`Steer::SilentNode`] walk.
    cut_off: cut_off::CutOff,
    /// The reads of a [`Steer::SilentNode`] walk.
    silence: silent::Silence,
    /// The move of a [`Steer::RemovedLeader`] walk.
    removed_leader: removed::RemovedLeader,
    /// The links of a [`Steer::SlowLinks`] walk.
    slow_links: slow_links::SlowLinks,
    /// The writes of a [`Steer::LostProxy`] walk.
    steady: steady::Steady,
    /// The slow proxy leaders of a [`Steer::LostProxy`] walk.
    slow_proxies: Vec<steady::SlowProxy>,
    /// The proxy leader of a [`Steer::LostProxy`] walk that reaches no
    /// acceptor.
    cut_proxy: Option<ProxyId>,
    /// The member of a [`Steer::LostMember`] walk, and its writes.
    lost_member: lost_member::LostMember,
    /// The newest beat that each proxy leader answered to a node.
    proxy_beats: BTreeMap<ProxyId, (Ballot, u64)>,
    /// The hosts whose reader folded a refusal of the node that was cut off.
    refused_in_the_cut: BTreeSet<NodeId>,
    /// A reader's round carries up to this many reads, drawn per seed.
    flush_reads: usize,
    /// A compacting walk stepped a leader down after it compacted
    /// ([`Steer::Compacting`]).
    stepped_after_compaction: bool,
    /// The writing client of the journal.
    client: Client,
    /// The many writers of the journal (`cluster/writers.rs`).
    writers: writers::Writers,
    /// The faults stopped (`Model::calm`): no steer drops a message, except the cut
    /// of [`Steer::CutOffNode`] (`cluster/cut_off.rs`) or
    /// [`Steer::SilentNode`] (`cluster/silent.rs`) and the votes of
    /// [`Steer::RemovedLeader`] (`cluster/removed.rs`).
    calmed: bool,
    /// The matchmakers whose disk a crash wiped
    /// ([`Flavor::matchmaker_wipes`]): none serves under its id again.
    wiped: BTreeSet<MatchmakerId>,
    /// The highest leader uuid a client used.
    next_uuid: u128,
    /// The id of the claiming client's last request.
    next_claim: u64,
    /// Per node, whether it led at its last drain: with no replica tier,
    /// only a node that leads answers clients ([`REPLIER`]).
    leading: BTreeMap<NodeId, bool>,
    crash_odds: CrashOdds,
    /// What the chaos does to the answers bound for the proxy leaders:
    /// drawn per seed.
    proxy_answers: ProxyAnswers,
    /// The highest ballot a leader was seen at.
    leader_ballot: Option<paros_consensus::Ballot>,
    /// The ballots [`Mutant::EarlyGc`] asked GC at.
    early_gc: BTreeSet<paros_consensus::Ballot>,
    /// The steps recorded for the trace check so far.
    tracer: trace::Tracer,
    /// The owners of the matchmaker set, by index.
    owners: Vec<handover::OwnerSite>,
    /// The nodes the operator retired: down for good.
    retired: BTreeSet<NodeId>,
    /// The reconfigurations the operator asked for: each ballot and the
    /// members it names.
    asked: Vec<(Ballot, Vec<NodeId>)>,
    /// The nodes that a configuration named and a later reconfiguration the
    /// operator asked for left out, and the nodes that the operator or a
    /// controller asked the matchmakers to check for retirement. On a walk where a node may retire
    /// ([`Flavor::retires`]), a removed node id is never named again
    /// (`301b57d:specs/tla/retire-fence`, `Rebook = FALSE`), since a retirement is
    /// final.
    removed: BTreeSet<NodeId>,
    /// The node a [`Steer::Retiring`] or [`Steer::HeldCheck`] operator asked
    /// the matchmakers to check, and retires on its next retire moves while
    /// it may still.
    checking: Option<NodeId>,
    /// The node a [`Steer::Retiring`] walk holds back at an operator
    /// reconfiguration: it hears nothing until the operator retires a node,
    /// then campaigns at once with what it stores (`Cluster::held_back_campaigns`).
    held_back: Option<NodeId>,
    /// The nodes for which the network loses what they would learn
    /// ([`Steer::SlowLearners`]): each spare, with no end while no
    /// reconfiguration names it, and then with the ticks that are left.
    slow_learners: BTreeMap<NodeId, Option<u64>>,
    /// The beats that wait for a slow learner node while its disk is slow
    /// ([`Cluster::queues_a_beat`]): its next message steps them first, in
    /// the same batch.
    queued_beats: BTreeMap<NodeId, Vec<Message>>,
    /// The deposed leader and the members that hear no later ballot
    /// ([`Steer::OldLeader`]).
    old_side: Option<old_leader::OldSide>,
    /// Whether the long timeouts of the old-leader and seated-again steers
    /// ended.
    settled_clocks: bool,
    /// The matchmaker that a [`Steer::HeldCheck`] walk holds down while a
    /// retirement check runs, and the node that asked the check
    /// (`Cluster::release_held_check`).
    held_for_check: Option<(MatchmakerId, NodeId)>,
    /// The script of a [`Steer::HeldCheck`] walk (`cluster/dropped.rs`).
    dropped: dropped::Dropped,
    /// A steer: the member that an owner starved of its bootstrap before it
    /// crashed, and the generation of the set it lacks. In a
    /// [`Steer::StarvedMember`] walk, until that set is no longer in force
    /// or the member serves it, the walk does not crash that member, so the
    /// owners heal it by a handover of the set to itself
    /// (`reach::OWNER_SELF_HANDOVER`) and not by a spare. Every other walk
    /// crashes it as any party.
    starved_member: Option<(MatchmakerId, MatchmakerGeneration)>,
    /// The late nodes each node and each replica admitted to its pool. The deployment's
    /// registry is durable: a node that boots admits them again.
    admitted: BTreeMap<NodeId, BTreeSet<NodeId>>,
    /// The late matchmakers each node admitted to its matchmaker pool, read
    /// again when the node boots.
    matchmakers_admitted: BTreeMap<NodeId, BTreeSet<MatchmakerId>>,
    /// The FNV-1a fold of every batch a party of the core handed this
    /// driver ([`Cluster::ready_digest`]).
    ready_digest: u64,
    /// The journal controllers of a flavor with
    /// [`controllers`](Flavor::controllers).
    control: control::Controllers,
}

impl Model for Cluster {
    type Msg = Envelope;
    type Node = Party;
    type Action = Action;
    type Event = ClusterEvent;

    fn new(cx: &mut Cx<'_, Self>) -> Self {
        Self::build(Flavor::multi_paxos(), cx)
    }

    fn actions() -> &'static [Action] {
        ACTIONS
    }

    fn weight(action: Action, phase: Phase) -> u32 {
        // Columns: chaos, quiet, settle. In the settle phase a weight is a
        // switch: only the clock runs.
        let [chaos, quiet, settle] = match action {
            Action::Tick => [18, 12, 1],
            Action::Propose => [17, 4, 0],
            Action::Read => [4, 3, 0],
            Action::Claim
            | Action::Truncate
            | Action::Reconfigure
            | Action::Retire
            | Action::Handover => [2, 1, 0],
            Action::StepDown | Action::Rot | Action::Usurp => [2, 0, 0],
            // A late node stays outside most pools for a while: a pool
            // catches up slowly, and every pool admits it once the faults
            // stop (`Cluster::calm`).
            Action::Admit => [1, 0, 0],
        };
        match phase {
            Phase::Chaos => chaos,
            Phase::Quiet => quiet,
            Phase::Settle => settle,
        }
    }

    fn act(&mut self, action: Action, cx: &mut Cx<'_, Self>) {
        if !self.flavor.allows(action) {
            return;
        }
        if self.a_loss_is_shielded()
            && matches!(
                action,
                Action::StepDown | Action::Usurp | Action::Reconfigure
            )
        {
            return;
        }
        match action {
            Action::Tick => self.tick_all(cx),
            Action::Propose if self.flavor.steer == Steer::Compacting => {
                self.write_and_truncate(cx);
            }
            Action::Propose
                if matches!(
                    self.flavor.steer,
                    Steer::Retiring | Steer::SlowLearners | Steer::OldLeader
                ) && cx.rng().chance(1, 2) =>
            {
                self.operate(cx);
            }
            Action::Propose
                if self.flavor.steer == Steer::Reconfiguring && cx.rng().chance(1, 4) =>
            {
                self.reconfigure(cx);
            }
            // The clients are silent, so the acceptor floor covers the log
            // before node 0 stops.
            Action::Propose
                if self.flavor.steer == Steer::BehindReplicas && cx.phase() == Phase::Quiet => {}
            Action::Propose if self.flavor.steer == Steer::BehindReplicas => {
                self.write_claimed(cx);
            }
            // A leader deposed while its followers lag: the next one starts
            // below its watermark ([`ProxyAnswers::Lost`]).
            Action::Propose
                if self.flavor.steer == Steer::StalledProxyRounds && cx.rng().chance(1, 4) =>
            {
                self.usurp(cx);
            }
            Action::Propose if self.flavor.clients == Clients::ManyWriters => self.write_many(cx),
            Action::Propose => self.propose(cx),
            Action::Claim => self.claim(cx),
            Action::StepDown => self.step_down(cx),
            Action::Usurp => self.usurp(cx),
            Action::Truncate => self.truncate(cx),
            Action::Read => self.read(cx),
            Action::Reconfigure => self.reconfigure(cx),
            Action::Rot => self.rot(cx),
            Action::Retire => self.retire(cx),
            Action::Admit => self.admit(cx),
            Action::Handover => {
                let _ = self.handover(cx);
            }
        }
    }

    fn deliver(&mut self, envelope: Envelope, cx: &mut Cx<'_, Self>) {
        if self
            .held_back
            .is_some_and(|id| envelope.to == Party::Node(id))
            && cx.phase() != Phase::Settle
        {
            // The network loses what a held-back node would hear.
            return;
        }
        if self.answers_unheard(&envelope) || self.loses_the_check(&envelope.to, &envelope.msg) {
            return;
        }
        let Some(envelope) = self.reaches_the_member(envelope) else {
            return;
        };
        if self.learns_slowly(&envelope) {
            sometimes!(true, reach::SLOW_LEARNER);
            return;
        }
        match (envelope.to, envelope.msg) {
            (Party::Owner(index), Wire::ReconfigureReply(reply)) => {
                self.owner_reply(index, reply, cx);
            }
            (
                Party::Node(id) | Party::Replica(id),
                Wire::Paxos(msg @ (Message::PreReadAck { .. } | Message::ReadRefused { .. })),
            ) => self.reader_step(id, msg, cx),
            (Party::Node(id), wire) => {
                if self.node(id).live.is_none() {
                    return;
                }
                if let Wire::MatchReply(reply) = &wire {
                    self.discover(id, reply, cx);
                    self.hears_a_refusal(id, reply);
                }
                if let Wire::Paxos(msg) = &wire
                    && (self.cut_from(id, msg)
                        || self.deafens(id, msg)
                        || self.lost_to_a_follower(id, msg))
                {
                    return;
                }
                if self.starves_the_removed_leader(id, &wire) {
                    return;
                }
                if self.tampers_with_an_answer(id, &wire, cx) {
                    return;
                }
                self.note_answer(&wire);
                match wire {
                    Wire::Paxos(mut msg) => {
                        self.plant_in(&mut msg, cx);
                        self.hears_a_replica(id, &mut msg, cx);
                        self.judge_jump(id, &msg);
                        if let Message::Nack { from, floor, .. } = &msg {
                            self.tracer.taught(id, *from, *floor);
                        }
                        if self.queues_a_beat(id, &msg, cx) {
                            return;
                        }
                        let queued = self.queued_beats.remove(&id).unwrap_or_default();
                        sometimes!(!queued.is_empty(), reach::QUEUED_BEATS);
                        let node = self.nodes[Self::index(id.0)].live.as_mut();
                        let node = node.expect("a live node");
                        for beat in queued {
                            self.tracer.counts(node, &beat);
                            node.step(beat);
                        }
                        self.tracer.counts(node, &msg);
                        let led = node.is_leader();
                        node.step(msg);
                        // A driver may take the packets that wait before it writes one
                        // batch: a write of a client can share the one of the win. A steer
                        // counts on no such write once the faults stopped.
                        let won = !led && node.is_leader();
                        if won && cx.phase() == Phase::Chaos && cx.rng().chance(1, 4) {
                            self.write_with_the_win(id, cx);
                            return;
                        }
                    }
                    Wire::MatchReply(reply) => {
                        let node = self.node_mut(id).live.as_mut().expect("a live node");
                        let _ = node.step_matchmaker(reply);
                    }
                    Wire::GcAck(ack) => self.gc_ack(id, ack),
                    Wire::FormerHolds(_)
                    | Wire::AskFormer(_)
                    | Wire::Match(_)
                    | Wire::Gc(_)
                    | Wire::Reconfigure(_)
                    | Wire::ReconfigureReply(_) => {
                        unreachable!("a node gets no request of a matchmaker or of a former store")
                    }
                }
                self.drain_node(id, cx);
            }
            (Party::Proxy(id), Wire::Paxos(msg)) => self.deliver_to_proxy(id, msg, cx),
            (Party::Replica(id), wire) => self.deliver_to_replica(id, wire, cx),
            (Party::Matchmaker(id), Wire::Match(request)) => self.match_request(id, request, cx),
            (Party::Matchmaker(id), Wire::Gc(request)) => self.gc_request(id, &request, cx),
            (Party::Matchmaker(id), Wire::Reconfigure(request)) => {
                self.reconfigure_request(id, request, cx);
            }
            (to, wire) => unreachable!("no party sends {wire:?} to {to:?}"),
        }
    }

    fn nodes(&self) -> Vec<Party> {
        let mut parties: Vec<Party> = self.nodes.iter().map(|s| Party::Node(s.id)).collect();
        parties.extend(self.proxies.iter().map(|s| Party::Proxy(s.id)));
        parties.extend(self.replicas.iter().map(|s| Party::Replica(s.id)));
        parties.extend(self.matchmakers.iter().map(|s| Party::Matchmaker(s.id)));
        if self.flavor.allows(Action::Handover) {
            parties.extend((0..handover::OWNERS).map(Party::Owner));
        }
        parties
    }

    /// A steer: a node whose disk holds writes that no fsync covers yet is
    /// three times as likely to crash as another party, so a crash that
    /// loses them ([`reach::LOST_UNSYNCED`]) does not hang on the schedule.
    /// Such a window is short (the next synced batch closes it, except a win), and a
    /// crash in it is a legal fault: the contract lets a relaxed batch wait
    /// for the next fsync.
    fn node_weight(&self, party: &Party) -> u32 {
        match *party {
            // One leader hears the lost store and the new one.
            _ if self.a_loss_is_shielded() && self.is_up(party) => 0,
            Party::Node(id)
                if self.node(id).live.is_some() && self.node(id).disk.unsynced() > 0 =>
            {
                3
            }
            Party::Matchmaker(id)
                if self.flavor.steer == Steer::StarvedMember
                    && self.matchmaker(id).live.is_some()
                    && self.starved_member.is_some_and(|(m, _)| m == id) =>
            {
                0
            }
            _ => 1,
        }
    }

    fn is_up(&self, party: &Party) -> bool {
        match *party {
            Party::Node(id) => self.node(id).live.is_some(),
            Party::Proxy(id) => self.proxy(id).live.is_some(),
            Party::Replica(id) => self.replica(id).live.is_some(),
            Party::Matchmaker(id) => self.matchmaker(id).live.is_some(),
            Party::Owner(index) => self.owners[Self::index(index)].live.is_some(),
        }
    }

    fn crash(&mut self, party: &Party, cx: &mut Cx<'_, Self>) {
        match *party {
            Party::Node(id) => self.crash_node(id, cx),
            Party::Proxy(id) => {
                let keep = self.flavor.mutant == Some(Mutant::KeepProxyRounds);
                let site = self.proxy_mut(id);
                let pending = site
                    .live
                    .as_ref()
                    .is_some_and(|p| !p.pending_rounds().is_empty());
                sometimes!(pending, reach::PROXY_CRASH);
                if !keep {
                    site.live = None;
                } else if pending {
                    cx.record(ClusterEvent::Planted);
                }
                let event = trace::Tracer::proxy_crash(id);
                cx.record(event);
            }
            Party::Replica(id) if self.may_wipe_replica(id) && cx.rng().chance(1, 3) => {
                self.wipe_replica(id, cx);
            }
            Party::Replica(id) => {
                self.crash_replica(id, cx);
            }
            Party::Owner(index) => self.crash_owner(index),
            Party::Matchmaker(id) => {
                // A `LaterWipe` walk keeps the last spare for a matchmaker
                // that a handover brought into a later generation.
                let keep = self.flavor.steer == Steer::LaterWipe
                    && self.wiped.len() as u64 + 1 >= self.flavor.matchmaker_spares
                    && self.matchmaker(id).generation().0 == 0;
                if !keep && self.may_wipe(id) && cx.rng().chance(1, 3) {
                    self.wipe_matchmaker(id);
                } else {
                    self.matchmaker_mut(id).live = None;
                }
            }
        }
    }

    fn restart(&mut self, party: &Party, cx: &mut Cx<'_, Self>) {
        match *party {
            Party::Node(id) => {
                // A retired node stays down for good, and so does a node
                // that stopped for good.
                if self.node(id).live.is_none()
                    && !self.retired.contains(&id)
                    && !self.control.dead.contains(&id)
                {
                    self.boot_node(id, true, cx);
                }
            }
            Party::Proxy(id) => {
                let config = self.proxy_config();
                let site = self.proxy_mut(id);
                if site.live.is_none() && !site.dead_for_good {
                    site.live = Some(ProxyLeader::new(id, &config));
                }
            }
            Party::Replica(id) => {
                if self.replica(id).live.is_none() {
                    let limits = self.flavor.limits;
                    let admitted: Vec<NodeId> = self.admitted(id).into_iter().collect();
                    let site = self.replica_mut(id);
                    site.disk.keep_recent(limits.window_bytes);
                    let mut replica = ReplicaNode::new(replica_rank(id), &*site.disk, limits);
                    // The registry is durable: a replica that boots admits
                    // again the late nodes it admitted.
                    let _ = replica.extend_pool(&admitted);
                    // The boot folds the durable prefix; the learned records
                    // above it that it reads back it learns again, and its
                    // walk reports them as it folds them.
                    let from = site
                        .disk
                        .hard_state()
                        .chosen_index
                        .map_or(Slot(0), |ci| Slot(ci.0 + 1))
                        .max(paros_consensus::Storage::learned_first(&*site.disk));
                    site.live = Some(replica);
                    cx.record(ClusterEvent::ReplicaBoot { replica: id, from });
                    self.drain_replica(id, cx);
                }
            }
            // A matchmaker that the controllers' walk holds down stays
            // down until the member that stopped for good is replaced.
            Party::Matchmaker(id) => {
                if self.control.held != Some(id)
                    && self.held_for_check.is_none_or(|(held, _)| held != id)
                {
                    let site = self.matchmaker_mut(id);
                    let was_down = site.live.is_none();
                    site.boot();
                    sometimes!(was_down && site.lost_its_store(), reach::MATCHMAKER_WIPED);
                }
            }
            Party::Owner(index) => self.restart_owner(index, cx),
        }
    }

    fn calm(&mut self, cx: &mut Cx<'_, Self>) {
        // The last loss of the chaos: every `Accept`
        // and `Accepted` in flight. The network may lose any message, and a
        // round whose messages are lost decides only by a new round: the
        // leader's own, one election timeout later, or one a learner's
        // `Recover` asks for (`Mutant::NoRecover`, which the liveness judge
        // must see).
        cx.drop_where(|envelope| {
            matches!(
                envelope.msg,
                Wire::Paxos(Message::Accept { .. } | Message::Accepted { .. })
            )
        });
        self.calmed = true;
        // A pool that lags the deployment's registry is a fault of the
        // walk. The contract of the core: the driver admits to the pool
        // (`extend_pool`) every node that its registry, a replicated log,
        // registers, so each fold reaches every registration once the
        // network is calm. Until then a party refuses a late node's
        // messages: that costs liveness, never safety, and the walk judges
        // safety through the whole lag. The node and replica pools catch up
        // here, with the other faults (a proxy leader keeps no pool). A
        // lagging-reader walk keeps every pool lagging through the quiet
        // phase. Every pool catches up when the settle rounds start
        // (`Cluster::tick_all`).
        if self.flavor.steer != Steer::LaggingReader {
            self.admit_nodes_and_replicas();
        }
        self.stop_for_good(cx);
        if self.flavor.steer == Steer::LostProxy {
            self.lose_a_proxy(cx);
            return;
        }
        self.lose_a_member(cx);
        // Some proxies stay dead for the tail: a new round of the leader,
        // which gives the slot to a live proxy, is the only way their
        // rounds decide. At most `f` of them, and never every proxy: a
        // configuration survives `f` failures with `f + 1` proxies
        // (Compartmentalized Paxos §3.1), and with every proxy gone no slot
        // decides again.
        let f = self
            .flavor
            .failures_of(Self::index(self.flavor.acceptors))
            .min(self.proxies.len().saturating_sub(1));
        let mut dead = self
            .proxies
            .iter()
            .filter(|site| site.dead_for_good)
            .count();
        for site in &mut self.proxies {
            if dead < f && !site.dead_for_good && cx.rng().chance(1, 3) {
                dead += 1;
                site.dead_for_good = true;
                if site.live.take().is_some() {
                    cx.record(trace::Tracer::proxy_crash(site.id));
                }
            }
        }
    }

    fn check(&mut self) {
        for site in &self.nodes {
            let Some(node) = &site.live else { continue };
            window::judge_durable(node.replica(), node.healed(), &site.disk, |s| {
                site.disk.durable_learned(s)
            });
            for (slot, command) in window::old_records(node.replica(), &site.disk) {
                self.ledger
                    .learned(&format!("node {}", site.id.0), slot, &command);
            }
            for (slot, command) in node.chosen_commands() {
                self.ledger
                    .learned(&format!("node {}", site.id.0), slot, command);
            }
            // A node holds its votes and, apart from them, its learned log.
            crate::oracle::memory::retained(
                &format!("node {}", site.id.0),
                node.retained_bytes(),
                node.acceptor()
                    .records()
                    .values()
                    .map(|(_, command)| command)
                    .chain(node.chosen_commands().map(|(_, command)| command)),
            );
        }
        for site in &self.replicas {
            let Some(replica) = &site.live else { continue };
            window::judge_durable(replica.replica(), replica.healed(), &site.disk, |s| {
                site.disk.durable_learned(s)
            });
            for (slot, command) in window::old_records(replica.replica(), &site.disk) {
                self.ledger
                    .learned(&format!("replica {}", site.id.0), slot, &command);
            }
            for (slot, command) in replica.chosen_commands() {
                self.ledger
                    .learned(&format!("replica {}", site.id.0), slot, command);
            }
            crate::oracle::memory::retained(
                &format!("replica {}", site.id.0),
                replica.retained_bytes(),
                replica.chosen_commands().map(|(_, command)| command),
            );
        }
    }

    fn converged(&self) -> Result<(), String> {
        // First the writers: a writer that waits sends its request again at
        // each timeout, so the leader holds an open round while it waits.
        self.writers.idle()?;
        self.silent_row_serves()?;
        self.cut_healed()?;
        self.removed_leader_gone()?;
        self.steady_leader()?;
        self.steady_grid()?;
        let leaders = self.leaders();
        let [leader] = leaders.as_slice() else {
            // The judge of the controllers names the state first.
            self.healed()?;
            return Err(format!("{} leaders", leaders.len()));
        };
        let node = self.node(*leader).live.as_ref().expect("a leader is up");
        let frontier = node.proposer().next_slot();
        if !node.proposer().rounds().by_slot().is_empty() || !node.delegated_rounds().is_empty() {
            return Err(format!(
                "leader {} holds open rounds {:?}",
                leader.0,
                node.proposer()
                    .rounds()
                    .by_slot()
                    .keys()
                    .collect::<Vec<_>>()
            ));
        }
        if self.flavor.matchmakers > 0 && node.gc_effective().is_none() {
            return Err(format!(
                "leader {} did not collect the configurations below its ballot",
                leader.0
            ));
        }
        for site in &self.proxies {
            if site
                .live
                .as_ref()
                .is_some_and(|p| !p.pending_rounds().is_empty())
            {
                return Err(format!(
                    "proxy {} holds pending rounds {:?}",
                    site.id.0,
                    site.live.as_ref().map(ProxyLeader::pending_rounds)
                ));
            }
        }
        for site in self
            .nodes
            .iter()
            .filter(|s| !self.retired.contains(&s.id) && !self.control.dead.contains(&s.id))
        {
            let reached = site.live.as_ref().map(|n| n.replica().first_unchosen());
            if reached.is_none_or(|r| r < frontier) {
                return Err(format!(
                    "node {} reached {reached:?}, the frontier is {}",
                    site.id.0, frontier.0
                ));
            }
        }
        for site in &self.replicas {
            let reached = site.live.as_ref().map(|r| r.replica().first_unchosen());
            if reached.is_none_or(|r| r < frontier) {
                return Err(format!(
                    "replica {} reached {reached:?}, the frontier is {}",
                    site.id.0, frontier.0
                ));
            }
        }
        self.reads_answered()?;
        self.healed()
    }

    fn describe(&self) -> String {
        let mut out = format!("flavor {}", self.flavor.name);
        for site in &self.nodes {
            let _ = write!(
                out,
                "\n  node {}: up={} disk promise {:?} chosen {:?} floor {:?}",
                site.id.0,
                site.live.is_some(),
                site.disk.hard_state().max_promised_ballot,
                site.disk.hard_state().chosen_index,
                paros_consensus::Storage::first_slot(&*site.disk),
            );
            if let Some(node) = &site.live {
                let _ = write!(
                    out,
                    " role {:?} ballot {:?} next {} rounds {:?} delegated {:?}",
                    node.role(),
                    node.ballot(),
                    node.proposer().next_slot().0,
                    node.proposer()
                        .rounds()
                        .by_slot()
                        .keys()
                        .collect::<Vec<_>>(),
                    node.delegated_rounds(),
                );
            }
        }
        for site in &self.proxies {
            let _ = write!(
                out,
                "\n  proxy {}: up={} dead for good={} rounds {:?}",
                site.id.0,
                site.live.is_some(),
                site.dead_for_good,
                site.live.as_ref().map(ProxyLeader::pending_rounds),
            );
        }
        for site in &self.replicas {
            let _ = write!(
                out,
                "\n  replica {}: up={} reached {:?}",
                site.id.0,
                site.live.is_some(),
                site.live.as_ref().map(|r| r.replica().first_unchosen()),
            );
        }
        let _ = write!(out, "\n  chosen up to {:?}", self.ledger.highest_chosen());
        out
    }
}

impl Cluster {
    /// The cluster of `flavor`, every party up.
    ///
    /// # Panics
    ///
    /// If the flavor does not lay out a well-formed configuration.
    pub fn build(flavor: Flavor, cx: &mut Cx<'_, Self>) -> Self {
        let members: Vec<NodeId> = (0..flavor.acceptors).map(NodeId).collect();
        let pool: Vec<NodeId> = (0..flavor.acceptors + flavor.spares).map(NodeId).collect();
        let config = AcceptorConfig::new(members.clone(), flavor.quorum);
        let rule = Phase2Rule::new(&members, flavor.quorum);
        let crash_odds = CrashOdds::draw(cx);
        let slow = match flavor.steer {
            Steer::SlowLearners => flavor.acceptors..flavor.acceptors + flavor.spares,
            Steer::BehindReplicas => 1..flavor.acceptors,
            Steer::Compacting if cx.rng().chance(1, 2) => flavor.acceptors - 1..flavor.acceptors,
            _ => 0..0,
        };
        let slow_learners = slow.map(|id| (NodeId(id), None)).collect();
        // A reader's round carries one to four reads.
        let flush_reads = 1 + Self::index(cx.rng().below(4));
        let mut cluster = Self {
            config,
            nodes: Vec::new(),
            proxies: Vec::new(),
            replicas: Vec::new(),
            matchmakers: Vec::new(),
            ledger: Ledger::new(rule),
            held_retired: Retired::default(),
            seats: Seats::default(),
            losses: seats::Losses::default(),
            reads: Reads::default(),
            next_ctx: 1,
            readers: BTreeMap::new(),
            settle_reads: BTreeMap::new(),
            stopped_readers: BTreeMap::new(),
            cut_off: cut_off::CutOff::default(),
            silence: silent::Silence::default(),
            removed_leader: removed::RemovedLeader::default(),
            steady: steady::Steady::default(),
            slow_links: slow_links::SlowLinks::new(flavor.steer == Steer::SlowLinks),
            slow_proxies: Vec::new(),
            cut_proxy: None,
            lost_member: lost_member::LostMember::default(),
            proxy_beats: BTreeMap::new(),
            refused_in_the_cut: BTreeSet::new(),
            flush_reads,
            stepped_after_compaction: false,
            client: Client::default(),
            writers: writers::Writers::default(),
            calmed: false,
            wiped: BTreeSet::new(),
            next_uuid: 0,
            next_claim: 0,
            leading: BTreeMap::new(),
            crash_odds,
            proxy_answers: ProxyAnswers::of(flavor.steer),
            leader_ballot: None,
            early_gc: BTreeSet::new(),
            tracer: trace::Tracer::default(),
            owners: Vec::new(),
            retired: BTreeSet::new(),
            asked: Vec::new(),
            removed: BTreeSet::new(),
            checking: None,
            held_back: None,
            slow_learners,
            queued_beats: BTreeMap::new(),
            old_side: None,
            settled_clocks: false,
            held_for_check: None,
            dropped: dropped::Dropped::default(),
            starved_member: None,
            admitted: BTreeMap::new(),
            matchmakers_admitted: BTreeMap::new(),
            ready_digest: paros_consensus::types::FNV_OFFSET,
            control: control::Controllers::default(),
            pool,
            flavor,
        };
        cluster.owners = Self::boot_owners(&cluster.flavor, cx);
        cluster.nodes = cluster
            .pool
            .iter()
            .map(|id| NodeSite::new(*id, cluster.party_config(*id)))
            .collect();
        cluster.replicas = (0..cluster.flavor.replicas)
            .map(|i| {
                let id = NodeId(REPLICA_BASE + i);
                ReplicaSite::new(id, cluster.party_config(id), cluster.flavor.limits)
            })
            .collect();
        let bootstrap = cluster.bootstrap_matchmakers();
        cluster.matchmakers = cluster
            .matchmaker_ids()
            .iter()
            .map(|id| MatchmakerSite::new(*id, bootstrap.clone(), cluster.flavor.limits))
            .collect();
        cluster.proxies = (0..cluster.flavor.proxies)
            .map(|i| ProxySite::new(ProxyId(i), &cluster.proxy_config()))
            .collect();
        for id in cluster.pool.clone() {
            cluster.boot_node(id, false, cx);
        }
        for id in cluster.replica_ids() {
            cluster.drain_replica(id, cx);
        }
        cluster
    }

    /// Whether the driver of a party may crash now.
    fn may_crash(&self, cx: &Cx<'_, Self>) -> bool {
        cx.phase() == Phase::Chaos && !self.a_loss_is_shielded()
    }

    /// What a crash inside the write of `writes` leaves on `disk`, when one comes
    /// there and leaves an image of its own ([`Disk::tear`]). It aims at the
    /// batches that need an fsync, because they are few: in the walks that
    /// [`CrashOdds::inside`] names, and at one in two of the batches that seal
    /// a state in every walk. The relaxed writes tear in [`Self::draw_loss`].
    fn draw_tear(
        &self,
        disk: &Disk,
        writes: &[WriteOp],
        cx: &mut Cx<'_, Self>,
    ) -> Option<(Disk, Vec<WriteOp>)> {
        let sealed = writes.iter().any(seals);
        if !(self.crash_odds.inside || sealed)
            || !self.may_crash(cx)
            || MustSync::for_batch(writes) == MustSync::Relaxed
        {
            return None;
        }
        let odds = if sealed { 2 } else { CRASH_ODDS_DENSE };
        let tears = cx.rng().chance(1, odds);
        tears
            .then(|| disk.tear(writes, self.flavor.mutant))
            .flatten()
    }

    /// The crashes that hit the next batch of a party. A replica takes only the
    /// one before its persist: after it, a crash is the loss of its messages, which
    /// the network makes too.
    fn draw_crashes(&self, cx: &mut Cx<'_, Self>) -> Crashes {
        let chaos = self.may_crash(cx);
        let odds = self.crash_odds;
        Crashes {
            before: chaos && cx.rng().chance(1, odds.before),
            between: chaos && cx.rng().chance(1, CRASH_ODDS),
        }
    }

    /// The flavor of this cluster.
    #[must_use]
    pub fn flavor(&self) -> &Flavor {
        &self.flavor
    }

    /// The safety ledger.
    #[must_use]
    pub fn ledger(&self) -> &Ledger {
        &self.ledger
    }

    /// The read oracle.
    #[must_use]
    pub fn reads(&self) -> &Reads {
        &self.reads
    }

    /// The matchmaker pool: the bootstrap set and the spares.
    fn matchmaker_ids(&self) -> Vec<MatchmakerId> {
        (0..self.flavor.matchmakers + self.flavor.matchmaker_spares)
            .map(MatchmakerId)
            .collect()
    }

    /// The matchmaker set of generation 0.
    fn bootstrap_matchmakers(&self) -> Vec<MatchmakerId> {
        (0..self.flavor.matchmakers).map(MatchmakerId).collect()
    }

    /// The matchmakers that join the matchmaker pool late: the last
    /// matchmaker spares.
    fn late_matchmaker_ids(&self) -> Vec<MatchmakerId> {
        let all = self.flavor.matchmakers + self.flavor.matchmaker_spares;
        (all - self.flavor.late_matchmakers..all)
            .map(MatchmakerId)
            .collect()
    }

    /// The nodes that join the pool late: the last spares.
    fn late_ids(&self) -> Vec<NodeId> {
        let all = self.flavor.acceptors + self.flavor.spares;
        (all - self.flavor.late..all).map(NodeId).collect()
    }

    /// [`Steer::LaggingReader`] on a grid: the last row of the boot
    /// configuration. Before the settle rounds no `Prepare` from a moved
    /// node reaches node 2, and no `Prepare` reaches node 3 while its pool
    /// lags (`lost_to_a_lagging_pool`); a move leaves them out first, so
    /// that a move covers the
    /// configuration it leaves with one promise of that row only through
    /// the seal (`AcceptorConfig::has_phase1_seal`), and a reader on that
    /// row learns of the move from no answer (`readers::unwarned_row`).
    /// Empty on another walk.
    fn unwarned_members(&self) -> Vec<NodeId> {
        match self.flavor.quorum {
            QuorumSystem::Grid { rows, .. } if self.flavor.steer == Steer::LaggingReader => {
                self.config.phase1_addressees(Some(rows - 1))
            }
            _ => Vec::new(),
        }
    }

    /// Whether a lagging-reader walk skips the tick of node `id` before
    /// the settle rounds. Node 2's clock stands still, so it never
    /// campaigns and its read fence stays on the old configuration. The clock of any other node
    /// whose pool lags runs at a quarter of the rate, so it campaigns seldom
    /// and a leader that moved onto a late node keeps its leadership long
    /// enough to choose writes.
    fn skips_tick(&self, id: NodeId, cx: &mut Cx<'_, Self>) -> bool {
        if self.flavor.steer != Steer::LaggingReader || cx.phase() == Phase::Settle {
            return false;
        }
        id == NodeId(2) || (self.lags(id) && !cx.rng().chance(1, 4))
    }

    /// Whether a lagging-reader walk loses `envelope`, sent by `from`, until
    /// the settle rounds (#1228 (stale read by a lagging reader)). Node 2
    /// is cut from every node that moved (a late node, or one that admitted
    /// it): it hears no campaign and no beat of a leadership that moved. The
    /// other lagging nodes get no `Commit` and no catch-up from a node that
    /// moved, and lose a quarter of their `Prepare`s and of the read answers
    /// of a node that moved. A lagging reader can then promise a newer
    /// leadership, hold no vote of its writes, and still find, in node 2, an
    /// answer on its old basis.
    fn lost_to_a_lagging_pool(
        &self,
        from: NodeId,
        envelope: &Envelope,
        cx: &mut Cx<'_, Self>,
    ) -> bool {
        if self.flavor.steer != Steer::LaggingReader || cx.phase() == Phase::Settle {
            return false;
        }
        let Party::Node(to) = envelope.to else {
            return false;
        };
        let late = self.late_ids();
        let moved = late.contains(&from) || late.iter().any(|l| self.admitted(from).contains(l));
        if to == NodeId(2) {
            return moved;
        }
        if !self.lags(to) {
            return false;
        }
        match envelope.msg {
            // The log of a leadership that moved reaches a lagging pool
            // only once the pools catch up: its own votes then stay below
            // the writes that leadership chose.
            Wire::Paxos(Message::Commit { .. } | Message::CatchUpResponse { .. }) => moved,
            Wire::Paxos(Message::Prepare { .. }) => {
                self.unwarned_members().contains(&to) || cx.rng().chance(1, 4)
            }
            Wire::Paxos(Message::PreReadAck { .. }) => moved && cx.rng().chance(1, 4),
            _ => false,
        }
    }

    /// Whether the pool of node `id` lags: it is not a late node and has
    /// not admitted every late node.
    fn lags(&self, id: NodeId) -> bool {
        let late = self.late_ids();
        !late.contains(&id) && late.iter().any(|l| !self.admitted(id).contains(l))
    }

    /// Send what node `id` released, less what a lagging-reader walk
    /// loses on the way ([`Cluster::lost_to_a_lagging_pool`]) and less what
    /// a cut loses (`cluster/cut_off.rs`).
    fn send_from(&self, id: NodeId, out: Vec<Envelope>, cx: &mut Cx<'_, Self>) {
        for envelope in out {
            if !self.lost_to_a_lagging_pool(id, &envelope, cx)
                && !self.lost_to_the_cut(id, &envelope)
            {
                cx.send(envelope);
            }
        }
    }

    /// The late nodes node `id` admitted to its pool.
    fn admitted(&self, id: NodeId) -> BTreeSet<NodeId> {
        self.admitted.get(&id).cloned().unwrap_or_default()
    }

    fn party_config(&self, id: NodeId) -> Config {
        let matchmakers = self.bootstrap_matchmakers();
        let late = self.late_ids();
        Config {
            peers: self.config.members().to_vec(),
            quorum_system: self.flavor.quorum,
            nodes: if matchmakers.is_empty() {
                Vec::new()
            } else {
                // A late node knows the whole pool; no other node boots
                // knowing a late node.
                self.pool
                    .iter()
                    .copied()
                    .filter(|n| *n == id || !late.contains(n))
                    .collect()
            },
            // No node boots knowing a late matchmaker.
            matchmaker_pool: {
                let late = self.late_matchmaker_ids();
                self.matchmaker_ids()
                    .into_iter()
                    .filter(|m| !late.contains(m))
                    .collect()
            },
            matchmakers,
            proxy_count: usize::try_from(self.flavor.proxies).expect("a few proxies"),
            replica_count: usize::try_from(self.flavor.replicas).expect("a few replicas"),
            unbatcher_count: usize::try_from(self.flavor.unbatchers).expect("a few unbatchers"),
            ..Config::new(id, paros_consensus::journal::JournalId::UNSET)
        }
    }

    /// The deployment a proxy leader reads: the bootstrap configuration
    /// with no counts (a proxy runs no proxy and no replica). A proxy keeps
    /// no pool: it judges each round over the configuration its delegation
    /// carried.
    fn proxy_config(&self) -> Config {
        let mut config = self.party_config(NodeId(0));
        config.proxy_count = 0;
        config.replica_count = 0;
        config
    }

    fn replica_ids(&self) -> Vec<NodeId> {
        self.replicas.iter().map(|s| s.id).collect()
    }

    fn index(id: u64) -> usize {
        usize::try_from(id).expect("a small id")
    }

    fn node(&self, id: NodeId) -> &NodeSite {
        &self.nodes[Self::index(id.0)]
    }

    fn node_mut(&mut self, id: NodeId) -> &mut NodeSite {
        &mut self.nodes[Self::index(id.0)]
    }

    fn proxy(&self, id: ProxyId) -> &ProxySite {
        &self.proxies[Self::index(id.0)]
    }

    fn proxy_mut(&mut self, id: ProxyId) -> &mut ProxySite {
        &mut self.proxies[Self::index(id.0)]
    }

    fn replica(&self, id: NodeId) -> &ReplicaSite {
        &self.replicas[Self::index(id.0 - REPLICA_BASE)]
    }

    fn replica_mut(&mut self, id: NodeId) -> &mut ReplicaSite {
        &mut self.replicas[Self::index(id.0 - REPLICA_BASE)]
    }

    fn matchmaker(&self, id: MatchmakerId) -> &MatchmakerSite {
        &self.matchmakers[Self::index(id.0)]
    }

    fn matchmaker_mut(&mut self, id: MatchmakerId) -> &mut MatchmakerSite {
        &mut self.matchmakers[Self::index(id.0)]
    }

    fn leaders(&self) -> Vec<NodeId> {
        self.nodes
            .iter()
            .filter(|s| s.live.as_ref().is_some_and(ColocatedNode::is_leader))
            .map(|s| s.id)
            .collect()
    }

    // ---- lifecycle --------------------------------------------------------

    /// What a crash keeps of the `unsynced` writes of a party. Half the crashes
    /// lose some of them: the contract lets a relaxed batch
    /// (`MustSync::Relaxed`) wait for the next fsync. They lose a suffix of
    /// them, or, when the crash comes inside that fsync, their chosen index.
    fn draw_loss(unsynced: usize, cx: &mut Cx<'_, Self>) -> Kept {
        if unsynced == 0 || !cx.rng().chance(1, 2) {
            Kept::All
        } else if cx.rng().chance(1, 3) {
            Kept::Records
        } else {
            Kept::First(Self::index(cx.rng().below(unsynced as u64)))
        }
    }

    /// Crash node `id`, and lose what [`Self::draw_loss`] says.
    fn crash_node(&mut self, id: NodeId, cx: &mut Cx<'_, Self>) {
        let mutant = self.flavor.mutant;
        let kept = Self::draw_loss(self.node(id).disk.unsynced(), cx);
        sometimes!(matches!(kept, Kept::First(_)), reach::LOST_UNSYNCED);
        sometimes!(kept == Kept::Records, reach::TORN_LEARN);
        if self.node_mut(id).crash(mutant, kept) {
            cx.record(ClusterEvent::Planted);
        }
        self.leading.remove(&id);
        self.queued_beats.remove(&id);
        self.forgets_the_script(id);
        // What the crash left on the disk is what the restart reads.
        let index = self.node(id).disk.hard_state().chosen_index;
        self.ledger.crashed(&format!("node {}", id.0), index);
    }

    /// Crash replica `id`, and lose what [`Self::draw_loss`] says.
    fn crash_replica(&mut self, id: NodeId, cx: &mut Cx<'_, Self>) {
        let kept = Self::draw_loss(self.replica(id).disk.unsynced(), cx);
        sometimes!(matches!(kept, Kept::First(_)), reach::REPLICA_LOST_UNSYNCED);
        sometimes!(kept == Kept::Records, reach::REPLICA_TORN);
        self.replica_mut(id).crash(kept);
        let index = self.replica(id).disk.hard_state().chosen_index;
        self.ledger.crashed(&format!("replica {}", id.0), index);
    }

    /// Boot node `id` from its disk; `again` when it ran before.
    fn boot_node(&mut self, id: NodeId, again: bool, cx: &mut Cx<'_, Self>) {
        if again {
            let upto = self
                .node(id)
                .disk
                .hard_state()
                .chosen_index
                .map_or(Slot(0), |ci| Slot(ci.0 + 1));
            let crash_lost = self.node_mut(id).take_lost_learned();
            let disk = &*self.node(id).disk;
            let faulty = paros_consensus::Storage::faulty_entries(disk);
            let learned_faulty = paros_consensus::Storage::learned_faulty(disk);
            for event in self
                .tracer
                .restart(id, upto, &faulty, &learned_faulty, &crash_lost)
            {
                cx.record(event);
            }
        }
        let limits = self.flavor.limits;
        let timeout = TIMEOUT_MIN + self.patience_of_the_slow(id);
        let site = self.node_mut(id);
        sometimes!(
            site.disk.hard_state().max_promised_ballot != paros_consensus::Ballot::zero(),
            reach::REBOOT
        );
        site.disk.keep_recent(limits.window_bytes);
        let mut node = ColocatedNode::new(&*site.disk, limits);
        node.set_election_timeout(timeout + cx.rng().below(TIMEOUT_SPREAD));
        let admitted: Vec<NodeId> = self.admitted(id).into_iter().collect();
        if !admitted.is_empty() {
            let _ = node.extend_pool(&admitted);
        }
        let matchmakers: Vec<MatchmakerId> = self
            .matchmakers_admitted
            .get(&id)
            .into_iter()
            .flatten()
            .copied()
            .collect();
        if !matchmakers.is_empty() {
            let _ = node.extend_matchmaker_pool(&matchmakers);
        }
        let site = self.node_mut(id);
        // A party never boots below its disk: the disk is the floor.
        let disk = site.disk.hard_state().chosen_index;
        assert!(
            node.replica().chosen_index() >= disk,
            "{}: node {} booted at {:?} below its disk at {disk:?}",
            crate::oracle::ledger::PREFIX_SHRINKS,
            id.0,
            node.replica().chosen_index(),
        );
        let hole = node.replica().fold_hole();
        site.live = Some(node);
        if let Some(event) = self.tracer.hole(id, hole) {
            cx.record(event);
        }
        let name = format!("node {}", id.0);
        self.ledger.disk_chosen(&name, disk);
        self.drain_node(id, cx);
    }

    // ---- draining ---------------------------------------------------------

    /// The FNV-1a fold of every batch that a node, a proxy leader or a
    /// replica of the core handed this driver, in order: what each party
    /// sent, wrote, learned and served. Two builds of the core that give
    /// the same digest on the same seed behave the same on it, which is
    /// how `tests/differential.rs` checks a change that says it changes no
    /// behaviour.
    #[must_use]
    pub fn ready_digest(&self) -> u64 {
        self.ready_digest
    }

    /// Fold the digest of one batch into [`Cluster::ready_digest`].
    fn fold_digest(&mut self, batch: u64) {
        self.ready_digest = fnv1a(self.ready_digest, &batch.to_le_bytes());
    }

    /// Run the driver loop of node `id` until its batches are empty.
    fn drain_node(&mut self, id: NodeId, cx: &mut Cx<'_, Self>) {
        let replicas = self.replica_ids();
        for _ in 0..DRAIN_LIMIT {
            let crashes = self.draw_crashes(cx);
            let mutant = self.flavor.mutant;
            self.recall_node(id, cx);
            let site = self.node_mut(id);
            let Some(node) = site.live.as_mut() else {
                return;
            };
            // A node sends to the pool it knows, which a late node may not
            // be in yet.
            let pool = node.pool().to_vec();
            let seen = Seen::of(node, &site.disk);
            let known = Known::of(node);
            let ready = node.ready();
            let digest = node_digest(id, &ready);
            let writes = ready.writes().to_vec();
            let mut batch: Vec<(Audience, Message)> = ready.messages().to_vec();
            let planted = plant(mutant, &mut batch);
            let planted = plant_driver(mutant, &known, &mut batch) || planted;
            let mut out = route(&batch, &pool, Some(id), &replicas);
            let committed = ready.committed().to_vec();
            let mut results = ready.results().to_vec();
            let read_states = ready.read_states().to_vec();
            let more = ready.recovery_batch().is_some();
            let (matches, mut gc) = split_matchmakers(&ready);
            let matchmaking = requests_of(&matches);
            out.extend(to_matchmakers(&matches, &gc));
            // The batch flies until its persist below (`Cluster::land`).
            let flight = ready.release();
            self.fold_digest(digest);
            let led = self.led(id, seen.leading.is_some());
            let planted = ((mutant == Some(Mutant::EarlyGc) || self.a_lost_store_collects(id))
                && self.early_gc(id, &seen, &mut gc, &mut out))
                || planted;
            if planted {
                cx.record(ClusterEvent::Planted);
            }
            let gc: Vec<GcRequest> = gc.into_iter().map(|(_, request)| request).collect();
            if writes.is_empty()
                && out.is_empty()
                && committed.is_empty()
                && results.is_empty()
                && read_states.is_empty()
                && !more
            {
                self.land_empty(id, flight, seen, cx);
                return;
            }
            plant_out(mutant, &mut out, id, &pool, &replicas);
            if crashes.before && !writes.is_empty() {
                sometimes!(true, reach::CRASH_BEFORE_PERSIST);
                self.crash_node(id, cx);
                cx.crashed(&Party::Node(id));
                return;
            }
            let writes = self.fold_batch(id, writes, &committed, cx);
            let traced = Traced {
                seen,
                writes: &writes,
                messages: &batch,
                matchmaking: &matchmaking,
                gc: &gc,
                committed: &committed,
            };
            if let Some(torn) = self.draw_tear(&self.node(id).disk, &writes, cx) {
                self.tear_node(id, torn, traced, cx);
                return;
            }
            let before = self.node(id).disk.hard_state().chosen_index;
            if mutant != Some(Mutant::SkipPersist) {
                self.persist_node(id, &writes);
            }
            self.land(id, flight);
            self.trace_batch(id, traced, before, cx);
            if !self.rot_at_compaction(id, &writes, cx) {
                // A fault stopped it between the persist and the send.
                return;
            }
            if self.crash_unsent(id, crashes.between, cx) {
                return;
            }
            let who = format!("node {}", id.0);
            for envelope in &out {
                if let Wire::Gc(request) = &envelope.msg {
                    self.gc_sent(id, request);
                }
                self.judge_sent(&who, envelope);
            }
            self.send_from(id, out, cx);
            if mutant == Some(Mutant::DropReplies) {
                results.pop();
            }
            self.node_learned(id, led, &committed, results, cx);
            sometimes!(!read_states.is_empty(), reach::NODE_READ);
            self.serve_reads(&who, id, &read_states, cx);
            if !self.after_batch(id) {
                return;
            }
        }
    }

    /// Whether node `id` crashes between its persist and its send: when
    /// `drawn` says so, or in the window of its unsynced writes. A persist that
    /// left writes no fsync covers opens that window, and the next synced
    /// batch closes it: the node crashes in it at the densest odds, and the
    /// crash may lose them ([`reach::LOST_UNSYNCED`]), as the contract allows.
    fn crash_unsent(&mut self, id: NodeId, drawn: bool, cx: &mut Cx<'_, Self>) -> bool {
        let window = self.may_crash(cx)
            && self.node(id).disk.unsynced() > 0
            && cx.rng().chance(1, CRASH_ODDS_DENSE);
        if !drawn && !window {
            return false;
        }
        sometimes!(true, reach::CRASH_BEFORE_SEND);
        self.crash_node(id, cx);
        cx.crashed(&Party::Node(id));
        true
    }

    /// Node `id` crashes inside the write of its batch: the disk
    /// keeps the records of the batch and loses its scalars ([`Disk::tear`]), and no
    /// message of the batch leaves.
    fn tear_node(
        &mut self,
        id: NodeId,
        (disk, kept): (Disk, Vec<WriteOp>),
        traced: Traced<'_>,
        cx: &mut Cx<'_, Self>,
    ) {
        let site = self.node_mut(id);
        let before = site.disk.hard_state().chosen_index;
        let held = site.disk.learned_slots();
        site.disk = disk;
        // The relaxed writes that waited for this fsync lost their chosen index.
        let index = site.disk.hard_state().chosen_index;
        self.ledger.crashed(&format!("node {}", id.0), index);
        self.persist_node(id, &kept);
        let site = self.node_mut(id);
        site.disk.sync();
        site.torn(&held);
        let vote =
            |op: &WriteOp| matches!(op, WriteOp::Acceptor(AcceptorWrite::AppendAccepted { .. }));
        sometimes!(kept.iter().any(vote), reach::TORN_VOTE);
        sometimes!(kept.iter().any(seals), reach::TORN_SEAL);
        // The node won a ballot of this batch only if its own vote says so: with
        // no record of the ballot on the disk, it never opened it.
        let opened: BTreeSet<Ballot> = kept
            .iter()
            .filter_map(|op| match op {
                WriteOp::Acceptor(AcceptorWrite::AppendAccepted { ballot, .. }) => Some(*ballot),
                _ => None,
            })
            .filter(|ballot| ballot.node == id)
            .collect();
        let mut seen = traced.seen;
        if seen
            .leading
            .is_some_and(|(ballot, _)| !opened.contains(&ballot))
        {
            seen.leading = self.tracer.leading(id);
            seen.fenced = true;
        }
        let messages: Vec<(Audience, Message)> = traced
            .messages
            .iter()
            .filter(|(_, message)| match message {
                Message::Prepare { ballot, .. } | Message::Accept { ballot, .. } => {
                    opened.contains(ballot)
                }
                _ => false,
            })
            .cloned()
            .collect();
        let traced = Traced {
            seen,
            writes: &kept,
            messages: &messages,
            matchmaking: &[],
            gc: &[],
            committed: traced.committed,
        };
        self.trace_batch(id, traced, before, cx);
        self.crash_node(id, cx);
        cx.crashed(&Party::Node(id));
    }

    /// The planted bugs of the network in a message that reaches a node.
    fn plant_in(&self, msg: &mut Message, cx: &mut Cx<'_, Self>) {
        let tampered = tamper(self.flavor.mutant, msg, false);
        if self.plant_floor(msg) || tampered {
            cx.record(ClusterEvent::Planted);
        }
    }

    /// Give a flushed batch back to its node: its writes are durable. The
    /// driver persists after it lets go of the buckets, so the core holds
    /// the rule of one batch in flight (`Ready::release`). A crash drops the
    /// flight with the node.
    fn land(&mut self, id: NodeId, flight: paros_consensus::node::Flight) {
        let node = self
            .node_mut(id)
            .live
            .as_mut()
            .expect("a batch in flight has a live node");
        node.durable(flight);
        assert!(!node.in_flight(), "a landed batch is out of flight");
    }

    /// Land an empty batch. It can still follow a change of leadership (a
    /// win with nothing to recover): the tracer records it.
    fn land_empty(
        &mut self,
        id: NodeId,
        flight: paros_consensus::node::Flight,
        seen: Seen,
        cx: &mut Cx<'_, Self>,
    ) {
        self.land(id, flight);
        let before = self.node(id).disk.hard_state().chosen_index;
        self.trace_batch(id, Traced::empty(seen), before, cx);
    }

    /// [`Mutant::EarlyGc`]: node `id` asks every matchmaker for GC at the
    /// ballot it leads, once, whatever its configuration learned.
    fn early_gc(
        &mut self,
        id: NodeId,
        seen: &Seen,
        gc: &mut Vec<(MatchmakerId, GcRequest)>,
        out: &mut Vec<Envelope>,
    ) -> bool {
        let (Some((ballot, _)), Some(set)) = (seen.leading, seen.set.as_ref()) else {
            return false;
        };
        if !self.early_gc.insert(ballot) {
            return false;
        }
        let request = GcRequest {
            from: id,
            generation: set.generation,
            watermark: ballot,
        };
        for m in set.members() {
            gc.push((*m, request));
            out.push(Envelope {
                to: Party::Matchmaker(*m),
                msg: Wire::Gc(request),
            });
        }
        true
    }

    /// After a batch of node `id`: advance its recovery and note the
    /// ballot of a leader. Returns whether the node still runs.
    fn after_batch(&mut self, id: NodeId) -> bool {
        let Some(node) = self.node_mut(id).live.as_mut() else {
            return false;
        };
        node.advance_recovery();
        if node.is_leader() {
            let ballot = node.ballot();
            sometimes!(
                self.leader_ballot.is_some_and(|b| b < ballot),
                reach::NEW_LEADER
            );
            self.leader_ballot = self.leader_ballot.max(Some(ballot));
        }
        true
    }

    /// Record the fold of the slots of a batch that no party folded before. It
    /// comes before the disk takes the batch: a floor that the batch writes drops
    /// them, so a party that boots on it folds from the next slot on.
    fn trace_folds(&mut self, committed: &[Committed], cx: &mut Cx<'_, Self>) {
        for c in committed {
            if let Some(event) = self.tracer.fold(c.slot, &c.outcomes) {
                cx.record(event);
            }
        }
    }

    /// Before node `id` persists `writes`: record the fold of the slots the
    /// batch applies, which comes before the floor it writes, and plant
    /// [`Mutant::CompactPastFold`] or [`Mutant::FloorOnCompaction`].
    fn fold_batch(
        &mut self,
        id: NodeId,
        mut writes: Vec<WriteOp>,
        committed: &[Committed],
        cx: &mut Cx<'_, Self>,
    ) -> Vec<WriteOp> {
        self.trace_folds(committed, cx);
        if self.flavor.mutant == Some(Mutant::CompactPastFold)
            && compact_past_fold(self.node(id).disk.hard_state().chosen_index, &mut writes)
        {
            cx.record(ClusterEvent::Planted);
        }
        if self.flavor.mutant == Some(Mutant::FloorOnCompaction) {
            writes = writes
                .into_iter()
                .flat_map(|op| {
                    let floor = match &op {
                        WriteOp::Truncate { first, .. } => Some(WriteOp::AcceptorFloor(*first)),
                        _ => None,
                    };
                    std::iter::once(op).chain(floor)
                })
                .collect();
        }
        writes
    }

    /// Record the steps of a batch of node `id` that reached its disk
    /// ([`trace`]); `before` is the disk's chosen index before the batch
    /// (`None`: nothing chosen).
    fn trace_batch(
        &mut self,
        id: NodeId,
        traced: Traced<'_>,
        before: Option<Slot>,
        cx: &mut Cx<'_, Self>,
    ) {
        let site = self.node(id);
        let after = site.disk.hard_state().chosen_index;
        let node = site.live.as_ref();
        let first = before.map_or(0, |s| s.0 + 1);
        let last = after.map_or(0, |s| s.0 + 1);
        let learned = (first..last)
            .filter_map(|s| {
                let command = node?.chosen_at(Slot(s)).or_else(|| {
                    traced
                        .committed
                        .iter()
                        .find(|c| c.slot.0 == s)
                        .map(|c| &c.command)
                });
                // An old record is only on disk.
                let cmd = command.map(Cmd::of).or_else(|| {
                    let (_, command) = site.disk.learned(Slot(s))?;
                    Some(Cmd::of(&command))
                });
                Some((Slot(s), cmd?))
            })
            .collect();
        // The basis of a plain node is its static configuration, bound to
        // no won ballot: only a deployment with matchmakers learns one.
        let basis = site
            .live
            .as_ref()
            .filter(|_| self.flavor.matchmakers > 0)
            .and_then(ColocatedNode::read_basis)
            .map(|basis| (basis.since, basis.fence));
        // The hole of the fold: `node/` reads it in `From` only under the
        // control `Alloc = "held"`; a campaign starts at the acceptor floor.
        let hole = site
            .live
            .as_ref()
            .and_then(|node| node.replica().fold_hole());
        if let Some(event) = self.tracer.hole(id, hole) {
            cx.record(event);
        }
        let events = self.tracer.batch(&trace::Batch {
            id,
            leading: traced.seen.leading,
            writes: traced.writes,
            messages: traced.messages,
            learned,
            known: traced.seen.known,
            prior: traced.seen.prior,
            matchmaking: traced.matchmaking,
            gc: traced.gc,
            basis,
            fenced: traced.seen.fenced,
        });
        for event in events {
            cx.record(event);
        }
    }

    /// Oracle 5 on a trim-point jump that reaches node `id`, before the
    /// node steps it.
    fn judge_jump(&mut self, id: NodeId, msg: &Message) {
        self.judge_jump_at(&format!("node {}", id.0), msg);
    }

    /// Oracle 5 on a trim-point page in flight to `who`: the journal state
    /// it carries is the one the rules give the chosen slots below its
    /// point, with the rows of its page of the client table. The check
    /// runs before the receiver steps the message, so a wrong state is
    /// named by the journal rules and not by a later assertion of the
    /// receiver. The whole table is judged where a jump is written.
    fn judge_jump_at(&mut self, who: &str, msg: &Message) {
        if let Message::TrimmedTo {
            point,
            state,
            start,
            next,
            ..
        } = msg
        {
            self.ledger.paged(who, *point, state, *start, *next);
        }
    }

    /// Node `id` hears `ack`. A frozen set is the owners' to finish: the node
    /// only stops counting its acks.
    fn gc_ack(&mut self, id: NodeId, ack: GcAck) {
        let node = self.node_mut(id).live.as_mut().expect("a live node");
        let open = node.gc_effective().is_none();
        let _ = node.step_matchmaker(ack);
        if open && node.gc_effective().is_some() {
            self.judge_collected(id);
        }
    }

    /// The GC floor of the leader `id` became effective: the members of its
    /// old configurations may go for good.
    fn judge_collected(&self, id: NodeId) {
        let node = self.node(id).live.as_ref().expect("a leader is up");
        // With no fence, no older configuration can have chosen a slot.
        let Some(fence) = node.gc_fence() else {
            return;
        };
        let config = node.acceptors();
        if self.flavor.replica_wipes && config.has_replicas() {
            // Judged when the request left (`Cluster::gc_sent`).
            assert!(
                self.seats.judged_gc_of(node.ballot()),
                "{GC_HELD}: node {} collected at {:?} with no request of its own",
                id.0,
                node.ballot()
            );
            return;
        }
        let learners: Vec<String> = if config.has_replicas() {
            (REPLICA_BASE..)
                .take(config.replica_count())
                .map(|id| format!("replica {id}"))
                .collect()
        } else {
            let members = config.members().iter();
            members.map(|id| format!("node {}", id.0)).collect()
        };
        let f = self.flavor.failures_of(config.members().len());
        self.ledger
            .collected(&format!("node {}", id.0), &learners, fence, f);
    }

    /// The bugs that raise the floor of a beat. Returns whether one did.
    fn plant_floor(&self, msg: &mut Message) -> bool {
        let point = match self.flavor.mutant {
            Some(Mutant::FloorOfALaterBallot) => self.floor_of_the_old_side(msg),
            Some(Mutant::FloorOfTwo) => self.second_report(),
            _ => None,
        };
        let (Some(point), Message::Heartbeat { floor, .. }) = (point, msg) else {
            return false;
        };
        *floor = point.max(*floor);
        true
    }

    /// The second highest report of the members ([`Mutant::FloorOfTwo`]).
    fn second_report(&self) -> Option<Slot> {
        let members = self.config.members().iter();
        let mut held: Vec<Slot> = members
            .filter_map(|id| self.ledger.report_of(&format!("node {}", id.0)))
            .collect();
        held.sort_unstable();
        held.len().checked_sub(2).map(|i| held[i])
    }

    /// Persist `writes` on node `id`'s disk and feed the ledger.
    fn persist_node(&mut self, id: NodeId, writes: &[WriteOp]) {
        let name = format!("node {}", id.0);
        let f = self.flavor.failures_of(self.config.members().len());
        // The whole batch is durable here, so a report counts for a floor beside it.
        for op in writes {
            if let WriteOp::Report(watermark) = op {
                self.ledger.reported(&name, *watermark);
            }
        }
        for op in writes {
            self.node_mut(id).disk.persist(op);
            match op {
                WriteOp::Acceptor(AcceptorWrite::AppendAccepted {
                    slot,
                    ballot,
                    value,
                }) => {
                    self.ledger.voted(id, *slot, *ballot, value);
                    let chosen = self.ledger.chosen().get(slot).copied();
                    sometimes!(chosen.is_some(), reach::CHOSEN);
                    if self.flavor.allows(Action::Reconfigure) {
                        let moved = chosen.is_some_and(|(at, _)| {
                            self.ledger.rule(at).members() != self.config.members()
                        });
                        sometimes!(moved, reach::CHOSEN_RECONFIGURED);
                    }
                }
                WriteOp::AcceptorFloor(floor) => self.ledger.floor_raised(&name, *floor, f),
                WriteOp::Truncate { .. } => sometimes!(true, reach::COMPACTED),
                WriteOp::TrimmedTo { point, state } => {
                    sometimes!(true, reach::TRIM_JUMP);
                    self.ledger.jumped(&name, *point, state);
                }
                _ => {}
            }
        }
        // The store of paros-journal writes the batch of a win alone.
        let wins = WriteOp::is_win(writes);
        let synced = !wins && MustSync::for_batch(writes) == MustSync::Sync;
        if wins {
            self.node_mut(id).disk.sync_win();
            sometimes!(self.node(id).disk.unsynced() > 0, reach::WIN_PASSED);
        } else if synced {
            self.node_mut(id).disk.sync();
        }
        let hard = self.node(id).disk.hard_state();
        self.ledger.promised(id, hard.max_promised_ballot);
        self.ledger.disk_chosen(&name, hard.chosen_index);
        if synced {
            self.ledger.synced(&name, hard.chosen_index);
        }
    }

    /// The oracles on a message that leaves `who`.
    fn judge_sent(&mut self, who: &str, envelope: &Envelope) {
        let Wire::Paxos(msg) = &envelope.msg else {
            return;
        };
        match msg {
            Message::Promise {
                from,
                ballot,
                accepted,
                ..
            } => self.ledger.promise_sent(*from, *ballot, accepted),
            Message::Accepted {
                from,
                ballot,
                slot,
                vhash,
            } => self.ledger.accepted_sent(*from, *slot, *ballot, *vhash),
            Message::Commit {
                ballot,
                slot,
                command,
                ..
            } => self.ledger.commit_sent(who, *slot, *ballot, command),
            Message::Accept {
                ballot,
                slot,
                command,
                ..
            } => self.ledger.proposed(who, *slot, *ballot, command),
            Message::Heartbeat { .. } => self.beat_sent(msg),
            _ => {}
        }
    }

    fn applied(
        &mut self,
        who: &str,
        slot: Slot,
        command: &Command,
        outcomes: &[Outcome],
        cx: &mut Cx<'_, Self>,
    ) {
        let before = self.ledger.applied(who, slot, command, outcomes);
        self.reads.applied(slot);
        if let Some(event) = self.tracer.fold(slot, outcomes) {
            cx.record(event);
        }
        if let Some(event) = self.tracer.applied(slot) {
            cx.record(event);
        }
        sometimes!(command.requests().len() > 1, reach::BATCH);
        if self.flavor.clients == Clients::ManyWriters {
            let writers: BTreeSet<ClientId> = command
                .requests()
                .iter()
                .zip(outcomes)
                .filter(|(r, o)| {
                    matches!(r.op, Op::Write(_)) && matches!(o, Outcome::Accepted { .. })
                })
                .map(|(r, _)| r.client)
                .collect();
            sometimes!(writers.len() > 1, reach::MULTI_TWO_WRITERS);
        }
        let mut view = before;
        for (request, outcome) in command.requests().iter().zip(outcomes) {
            self.applied_request(slot, request, outcome, &view);
            match outcome {
                Outcome::Trimmed(after) | Outcome::Leader(after) => view = *after,
                Outcome::Accepted { seq, count } => view.next_seq = Seq(seq.0 + count),
                _ => {}
            }
        }
    }

    /// The reach of one request that a party applied at `slot`, over the
    /// journal as it stood just `before` the request.
    fn applied_request(
        &mut self,
        slot: Slot,
        request: &Request,
        outcome: &Outcome,
        before: &JournalView,
    ) {
        if self.flavor.clients == Clients::ManyWriters {
            self.writers.applied(slot, request, outcome, before);
        }
        sometimes!(matches!(outcome, Outcome::Repeat(_)), reach::REPEAT);
        sometimes!(matches!(outcome, Outcome::Stale), reach::STALE);
        if let Op::Write(entry) = &request.op {
            self.client.heard(slot, entry, outcome);
            sometimes!(
                matches!(outcome, Outcome::Accepted { .. }),
                reach::WRITE_APPLIED
            );
            sometimes!(
                self.client.gap_refused && matches!(outcome, Outcome::Accepted { .. }),
                reach::WRITE_AFTER_GAP
            );
            sometimes!(
                matches!(outcome, Outcome::Duplicate { .. }),
                reach::DUPLICATE
            );
            sometimes!(
                matches!(outcome, Outcome::Refused(view)
                    if view.leader.is_some_and(|l| l != entry.leader)),
                reach::FENCED
            );
        }
        sometimes!(
            matches!(outcome, Outcome::Trimmed(after) if after.first_seq > before.first_seq),
            reach::TRUNCATE_MOVED
        );
        sometimes!(matches!(outcome, Outcome::Leader(_)), reach::SET_LEADER);
    }

    /// Node `id` `leads` at this drain: whether it led at the drain before
    /// it, and whether it leads now.
    fn led(&mut self, id: NodeId, leads: bool) -> (bool, bool) {
        (self.leading.insert(id, leads).unwrap_or(false), leads)
    }

    /// Node `id` (that led at the drain before this one and leads now, as
    /// `led` says) applied `committed` and sent `results`: the oracles of
    /// each slot and of each reply. With no replica tier, a node that led
    /// across the whole step answers every slot it applied.
    fn node_learned(
        &mut self,
        id: NodeId,
        led: (bool, bool),
        committed: &[Committed],
        results: Vec<ResultBatch>,
        cx: &mut Cx<'_, Self>,
    ) {
        let who = format!("node {}", id.0);
        for c in committed {
            self.applied(&who, c.slot, &c.command, &c.outcomes, cx);
        }
        if self.flavor.replicas == 0 && led.0 && led.1 {
            Self::replier_answers(&who, |_| Owes::Every, committed, &results);
        }
        self.answered(&who, Answerer::Node(id, led.0 || led.1), results);
    }

    /// Oracles on the results that `answerer` sent as `who`: the replica
    /// `slot % replicas` answers a slot, and another replica answers only
    /// copies in it; with no replica tier, only a
    /// node that leads answers. Each reply carries
    /// the outcome its request ran to. A batch names an unbatcher
    /// of the deployment, or none when it has none; the walk has no
    /// unbatcher of its own: the driver scatters each batch itself.
    fn answered(&mut self, who: &str, answerer: Answerer, results: Vec<ResultBatch>) {
        let replicas = self.flavor.replicas;
        let answerer = match (self.flavor.mutant, answerer) {
            (Some(Mutant::MisroutedResults), Answerer::Node(id, _)) => {
                let next = NodeId(id.0 + 1);
                Answerer::Node(next, self.leading.get(&next) == Some(&true))
            }
            (Some(Mutant::MisroutedResults), Answerer::Replica(rank)) => {
                assert!(replicas > 1, "a misrouted result needs another replica");
                Answerer::Replica(ReplicaId((rank.0 + 1) % replicas))
            }
            (_, answerer) => answerer,
        };
        for batch in results {
            let unbatchers = self.flavor.unbatchers;
            assert!(
                batch
                    .unbatcher
                    .map_or(unbatchers == 0, |u| u.0 < unbatchers),
                "{REPLIER}: {who} names unbatcher {:?} of {unbatchers}",
                batch.unbatcher
            );
            sometimes!(
                batch.unbatcher.is_some_and(|u| u.0 > 0),
                reach::LATER_UNBATCHER
            );
            match answerer {
                Answerer::Replica(rank) => {
                    let replier = replicas > 0 && rank.0 == batch.slot.0 % replicas;
                    assert!(
                        replier
                            || batch
                                .replies
                                .iter()
                                .all(|reply| self.ledger.holds_a_copy(reply)),
                        "{REPLIER}: {who} answered slot {}, the replier is rank {} of {replicas}",
                        batch.slot.0,
                        batch.slot.0 % replicas.max(1),
                    );
                    sometimes!(!replier, reach::REPLICA_REPLIED_COPY);
                }
                Answerer::Node(_, led) => {
                    assert!(
                        replicas == 0,
                        "{REPLIER}: {who} answered slot {} beside a tier of {replicas} replicas",
                        batch.slot.0
                    );
                    assert!(
                        led,
                        "{REPLIER}: {who} answered slot {}, and it does not lead",
                        batch.slot.0
                    );
                }
            }
            for mut reply in Unbatcher::scatter(batch) {
                if self.flavor.mutant == Some(Mutant::CorruptReply) {
                    reply.outcome =
                        Outcome::Refused(paros_consensus::journal::JournalView::default());
                }
                sometimes!(true, reach::REPLIED);
                sometimes!(
                    matches!(answerer, Answerer::Replica(_)),
                    reach::REPLICA_REPLIED
                );
                self.ledger.replied(who, &reply);
                self.writers.replied(&reply);
            }
        }
    }

    /// [`REPLIER`]: the replier `who` (a replica of the tier, or a node
    /// that leads with no tier) applied `committed` and sent `results`. For
    /// each slot it applied, its results hold the replies that it `owes`:
    /// one for each request of a client that did not come stale
    /// ([`Owes::Every`]), or one for each copy ([`Owes::Copies`]), carrying
    /// the request's outcome (the first outcome for a `Repeat`): the replies
    /// that the ledger's outcomes of the slot give, written again here.
    fn replier_answers(
        who: &str,
        owes: impl Fn(Slot) -> Owes,
        committed: &[Committed],
        results: &[ResultBatch],
    ) {
        let mut sent: BTreeMap<Slot, Vec<(ClientId, RequestId, Outcome)>> = BTreeMap::new();
        for batch in results {
            let replies = sent.entry(batch.slot).or_default();
            for reply in &batch.replies {
                replies.push((reply.client, reply.id, reply.outcome.clone()));
            }
        }
        for c in committed {
            let share = owes(c.slot);
            let expected: Vec<_> = c
                .command
                .requests()
                .iter()
                .zip(&c.outcomes)
                .filter(|(r, o)| r.client != ClientId::UNSET && **o != Outcome::Stale)
                .filter(|(_, o)| share == Owes::Every || matches!(o, Outcome::Repeat(_)))
                .map(|(r, o)| {
                    let first = match o {
                        Outcome::Repeat(first) => (**first).clone(),
                        other => other.clone(),
                    };
                    (r.client, r.id, first)
                })
                .collect();
            let got = sent.remove(&c.slot).unwrap_or_default();
            assert!(
                got == expected,
                "{REPLIER}: {who} owes {share:?} of slot {} and answered {got:?}, the slot gives {expected:?}",
                c.slot.0
            );
        }
        assert!(
            sent.is_empty(),
            "{REPLIER}: {who} answered slots {:?} it does not reply for",
            sent.keys().map(|s| s.0).collect::<Vec<_>>()
        );
    }

    /// Whether the chaos loses `msg` on its way to node `id`, a `Commit` or a
    /// catch-up page to a node that does not lead ([`ProxyAnswers::Lost`]).
    fn lost_to_a_follower(&self, id: NodeId, msg: &Message) -> bool {
        self.proxy_answers == ProxyAnswers::Lost
            && !self.calmed
            && matches!(
                msg,
                Message::Commit { .. } | Message::CatchUpResponse { .. }
            )
            && !self.leaders().contains(&id)
    }

    /// Whether the chaos loses `msg` on its way to a proxy leader
    /// ([`ProxyAnswers::Lost`]).
    fn lost_to_a_proxy(&self, msg: &Message) -> bool {
        self.proxy_answers == ProxyAnswers::Lost
            && !self.calmed
            && matches!(
                msg,
                Message::Accepted { slot, .. } if slot.0 / 2 % 2 == 1
            )
    }

    fn drain_proxy(&mut self, id: ProxyId, cx: &mut Cx<'_, Self>) {
        let pool = self.pool.clone();
        let replicas = self.replica_ids();
        let Some(proxy) = self.proxy_mut(id).live.as_mut() else {
            return;
        };
        let counters = proxy.counters();
        sometimes!(counters.duplicates > 0, reach::PROXY_DUPLICATE);
        sometimes!(counters.ignored > 0, reach::PROXY_IGNORED);
        sometimes!(counters.forgotten > 0, reach::PROXY_FORGOTTEN);
        let ready = proxy.ready();
        let messages = ready.messages().to_vec();
        ready.advance();
        self.fold_digest(digest_of(&(id, &messages)));
        let out = route(&messages, &pool, None, &replicas);
        let events = trace::Tracer::proxy_batch(id, &messages);
        for event in events {
            cx.record(event);
        }
        let who = format!("proxy {}", id.0);
        for envelope in &out {
            if matches!(envelope.msg, Wire::Paxos(Message::Commit { .. })) {
                sometimes!(true, reach::PROXY_COMMIT);
            }
            self.judge_sent(&who, envelope);
        }
        for envelope in out {
            cx.send(envelope);
        }
    }

    /// Oracle 5 on the whole table that the replica gathered from the pages of a
    /// trim point, and the watermarks that it reports.
    fn judge_replica_writes(&mut self, id: NodeId, who: &str, writes: &[WriteOp]) {
        for op in writes {
            match op {
                WriteOp::TrimmedTo { point, state } => {
                    self.ledger.jumped(who, *point, state);
                }
                WriteOp::Report(watermark) => {
                    self.ledger.reported(who, *watermark);
                    self.seats.reported(id, *watermark);
                }
                _ => {}
            }
        }
    }

    /// Replica `id` crashes inside the write of its batch, as
    /// [`Self::tear_node`] says for a node.
    fn tear_replica(
        &mut self,
        id: NodeId,
        (disk, kept): (Disk, Vec<WriteOp>),
        cx: &mut Cx<'_, Self>,
    ) {
        let who = format!("replica {}", id.0);
        let site = self.replica_mut(id);
        site.disk = disk;
        let index = site.disk.hard_state().chosen_index;
        for op in &kept {
            site.disk.persist(op);
        }
        site.disk.sync();
        let after = site.disk.hard_state().chosen_index;
        sometimes!(true, reach::REPLICA_TORN);
        self.ledger.crashed(&who, index);
        self.judge_replica_writes(id, &who, &kept);
        self.ledger.disk_chosen(&who, after);
        for before in [true, false] {
            for event in trace::replica_writes(id, &kept, before) {
                cx.record(event);
            }
        }
        self.crash_replica(id, cx);
        cx.crashed(&Party::Replica(id));
    }

    /// Replica `id` applied `committed`, and `results` answer the clients.
    fn replica_answers(
        &mut self,
        id: NodeId,
        committed: &[Committed],
        mut results: Vec<ResultBatch>,
    ) {
        let who = format!("replica {}", id.0);
        let rank = replica_rank(id);
        if self.flavor.mutant == Some(Mutant::DropReplies) {
            results.pop();
        }
        let replicas = self.flavor.replicas;
        if self.flavor.mutant == Some(Mutant::SilentCopies) {
            results.retain(|batch| batch.slot.0 % replicas == rank.0);
        }
        let owes = |slot: Slot| {
            if slot.0 % replicas == rank.0 {
                Owes::Every
            } else {
                Owes::Copies
            }
        };
        Self::replier_answers(&who, owes, committed, &results);
        self.answered(&who, Answerer::Replica(rank), results);
    }

    fn drain_replica(&mut self, id: NodeId, cx: &mut Cx<'_, Self>) {
        let pool = self.pool.clone();
        let who = format!("replica {}", id.0);
        for _ in 0..DRAIN_LIMIT {
            let crashes = self.draw_crashes(cx);
            self.recall_replica(id, cx);
            let site = self.replica_mut(id);
            let Some(replica) = site.live.as_mut() else {
                return;
            };
            let ready = replica.ready();
            let digest = digest_of(&(
                id,
                ready.writes(),
                ready.messages(),
                committed_digest(ready.committed()),
                ready.read_states(),
            ));
            let writes = ready.writes().to_vec();
            let out = former::route_own(route(ready.messages(), &pool, Some(id), &[]), id);
            let committed = ready.committed().to_vec();
            let results = ready.results().to_vec();
            let read_states = ready.read_states().to_vec();
            if writes.is_empty()
                && out.is_empty()
                && committed.is_empty()
                && results.is_empty()
                && read_states.is_empty()
            {
                replica.ready().advance();
                self.fold_digest(digest);
                return;
            }
            assert!(
                !writes.iter().any(|op| matches!(op, WriteOp::Acceptor(_))),
                "a replica never writes a vote"
            );
            if let Some(torn) = self.draw_tear(&self.replica(id).disk, &writes, cx) {
                self.fold_digest(digest);
                self.trace_folds(&committed, cx);
                self.tear_replica(id, torn, cx);
                return;
            }
            if crashes.before && !writes.is_empty() {
                self.fold_digest(digest);
                self.crash_replica(id, cx);
                cx.crashed(&Party::Replica(id));
                return;
            }
            let site = self.replica_mut(id);
            for op in &writes {
                site.disk.persist(op);
            }
            let synced = MustSync::for_batch(&writes) == MustSync::Sync;
            if synced {
                site.disk.sync();
            }
            // The core kept the batch: it lets go of old records only here, when
            // the report that covers them is durable.
            let replica = site.live.as_mut().expect("it runs still");
            replica.ready().advance();
            for event in trace::replica_writes(id, &writes, true) {
                cx.record(event);
            }
            let index = site.disk.hard_state().chosen_index;
            self.fold_digest(digest);
            self.judge_replica_writes(id, &who, &writes);
            self.ledger.disk_chosen(&who, index);
            if synced {
                self.ledger.synced(&who, index);
            }
            for envelope in out {
                self.replica_sent(id, &envelope);
                cx.send(envelope);
            }
            for c in &committed {
                sometimes!(true, reach::REPLICA_APPLIED);
                cx.record(ClusterEvent::ReplicaApply {
                    replica: id,
                    slot: c.slot,
                });
                self.applied(&who, c.slot, &c.command, &c.outcomes, cx);
            }
            self.replica_answers(id, &committed, results);
            for event in trace::replica_writes(id, &writes, false) {
                cx.record(event);
            }
            sometimes!(!read_states.is_empty(), reach::REPLICA_READ);
            self.serve_reads(&who, id, &read_states, cx);
            if let Some(replica) = self.replica_mut(id).live.as_mut() {
                replica.advance_recovery();
            }
        }
    }

    // ---- the clock and the clients ------------------------------------

    /// Mark a leader that misses more than one slot of every replica.
    fn sees_a_leader_behind(&self) {
        let held = self.replicas.iter().filter_map(|site| site.live.as_ref());
        let held = held.map(|r| r.replica().first_unchosen()).min();
        let behind = self.leaders().into_iter().any(|id| {
            let node = self.node(id).live.as_ref().expect("a leader is up");
            held.is_some_and(|held| node.replica().first_unchosen().0 + 1 < held.0)
        });
        sometimes!(behind, reach::BEHIND_REPLICAS);
    }

    fn tick_all(&mut self, cx: &mut Cx<'_, Self>) {
        if cx.phase() == Phase::Settle {
            self.admit_all();
            self.held_back = None;
            self.tick_removed_leader(cx);
            self.tick_steady(cx);
            self.tick_lost_member(cx);
            self.slow_learners.clear();
            if self.flavor.steer == Steer::BehindReplicas {
                if self.control.dead.is_empty() {
                    self.stop_node(NodeId(0), cx);
                }
                self.sees_a_leader_behind();
            }
        }
        self.slow_learners.retain(|_, left| {
            *left = left.map(|ticks| ticks.saturating_sub(1));
            *left != Some(0)
        });
        self.release_held_check(cx.phase() == Phase::Settle);
        self.tick_old_side(cx);
        self.tick_seats(cx);
        self.step_down_after_compaction(cx);
        for i in 0..self.proxies.len() {
            let id = ProxyId(i as u64);
            if self.proxy(id).live.is_some() {
                self.drain_proxy(id, cx);
            }
        }
        self.hear_slow_links(cx);
        let no_recover = self.flavor.mutant == Some(Mutant::NoRecover);
        let matchmaking = self.flavor.matchmakers > 0;
        let timeout = TIMEOUT_MIN + self.old_side_patience();
        for id in self.pool.clone() {
            if self.skips_tick(id, cx) {
                continue;
            }
            let timeout = timeout + self.patience_of_the_slow(id);
            let moving = self.slow_links_of(id, cx);
            let Some(node) = self.node_mut(id).live.as_mut() else {
                continue;
            };
            if no_recover && node.is_leader() {
                // The planted bug: a leader with no election clock.
                node.set_election_timeout(0);
            }
            let recovered = node.counters().recover_rounds;
            node.tick_over(|peer| moving.get(&peer).copied());
            sometimes!(node.stands(), reach::CLOCKS_STOOD);
            sometimes!(!moving.is_empty() && !node.stands(), reach::CLOCKS_PASSED);
            sometimes!(
                node.counters().recover_rounds > recovered,
                reach::RECOVER_ROUND
            );
            if node.needs_election_timeout() {
                node.set_election_timeout(timeout + cx.rng().below(TIMEOUT_SPREAD));
            }
            if matchmaking {
                node.resend_matchmaking();
                node.resend_gc();
            }
            self.drain_node(id, cx);
        }
        self.tick_owners(cx);
        self.follow_check(cx);
        self.tick_dropped(cx);
        for id in self.replica_ids() {
            if let Some(replica) = self.replica_mut(id).live.as_mut() {
                replica.tick();
                self.drain_replica(id, cx);
            }
        }
        self.tick_formers(cx);
        self.tick_readers(cx);
        if cx.phase() == Phase::Settle {
            self.tick_cut_off(cx);
            self.tick_silence(cx);
            self.settle_reads(cx);
        }
        self.control(cx);
        self.tick_writers(cx);
    }

    /// A leader the client reaches, and the journal as that leader folds it.
    /// Whether the network loses `msg` on its way to node `id`, a steer of
    /// the chaos: a leader misses every message that would depose it
    /// (a `Prepare`, an `Accept`, a `Heartbeat` or a `Nack` above its
    /// ballot), but hears every `Commit`. So a leader learns a
    /// slot chosen above its ballot while it still leads, the window that
    /// [`Cluster::pick_leader`] meets. A lost message is a fault the contract
    /// allows; once the faults stop (after the last loss at `calm`), this
    /// steer loses nothing.
    fn deafens(&self, id: NodeId, msg: &Message) -> bool {
        if self.calmed {
            return false;
        }
        let Some(node) = self.node(id).live.as_ref() else {
            return false;
        };
        if !node.is_leader() {
            return false;
        }
        let ballot = match msg {
            Message::Prepare { ballot, .. }
            | Message::Accept { ballot, .. }
            | Message::Heartbeat { ballot, .. }
            | Message::Nack { ballot, .. } => *ballot,
            _ => return false,
        };
        let deaf = ballot > node.ballot();
        sometimes!(deaf, reach::DEAF_LEADER);
        deaf
    }

    /// The leader a leader move acts on: only the later leader while an old
    /// side is cut ([`Steer::OldLeader`]), or else any leader.
    fn pick_leader(&self, cx: &mut Cx<'_, Self>) -> Option<NodeId> {
        if self.cuts_an_old_side() {
            return self.later_leader();
        }
        cx.rng().pick(&self.leaders()).copied()
    }

    /// The client of [`Steer::Compacting`]: as [`Self::write_claimed`], and it
    /// truncates after one write in two.
    fn write_and_truncate(&mut self, cx: &mut Cx<'_, Self>) {
        if self.write_claimed(cx) && cx.rng().chance(1, 2) {
            self.truncate(cx);
        }
    }

    /// A client that claims a journal that has no leader uuid, else writes.
    /// Returns whether it wrote. The journal refuses each write before a claim,
    /// so a walk whose clients stop early takes few writes without it.
    fn write_claimed(&mut self, cx: &mut Cx<'_, Self>) -> bool {
        let unclaimed = self.leaders().iter().any(|id| {
            self.node(*id)
                .live
                .as_ref()
                .is_some_and(|node| node.replica().journal().leader.is_none())
        });
        if unclaimed {
            self.claim(cx);
        } else {
            self.propose(cx);
        }
        !unclaimed
    }

    /// The first leader that compacted in a [`Steer::Compacting`] walk
    /// steps down, once: the next campaign asks the acceptors that
    /// compacted, over their floors. In half of the walks one node learned
    /// nothing until here, so it takes the state of a peer. Compactions come
    /// late in a walk, when the client's moves have stopped, so the clock makes
    /// this move.
    fn step_down_after_compaction(&mut self, cx: &mut Cx<'_, Self>) {
        if self.flavor.steer != Steer::Compacting || self.stepped_after_compaction {
            return;
        }
        let compacted = self.leaders().into_iter().find(|id| {
            self.node(*id)
                .live
                .as_ref()
                .is_some_and(|node| node.learned_floor() > Slot(0))
        });
        if let Some(leader) = compacted {
            self.stepped_after_compaction = true;
            self.slow_learners.clear();
            self.node_mut(leader)
                .live
                .as_mut()
                .expect("a leader is up")
                .step_down();
            self.drain_node(leader, cx);
        }
    }

    fn propose(&mut self, cx: &mut Cx<'_, Self>) {
        let Some(leader) = self.pick_leader(cx) else {
            return;
        };
        let journal = self
            .node(leader)
            .live
            .as_ref()
            .expect("a leader is up")
            .replica()
            .journal();
        // Most slots hold one request; some hold two or three, as a
        // batcher merges them.
        let count = if cx.rng().chance(1, 4) {
            2 + cx.rng().below(2)
        } else {
            1
        };
        let batch: Vec<Request> = (0..count)
            .map(|_| self.client.write(&journal, cx))
            .collect();
        self.propose_batch(leader, batch, cx);
    }

    /// The many writers write at a leader: a few send
    /// their pending request again, or start a new one.
    fn write_many(&mut self, cx: &mut Cx<'_, Self>) {
        let Some(leader) = self.pick_leader(cx) else {
            return;
        };
        let batch = self.writers.batch(leader, self.flavor.mutant, cx);
        if !batch.is_empty() {
            self.propose_batch(leader, batch, cx);
        }
    }

    /// The clients write at `leader`, which just won and did not hand out its batch
    /// yet: the write is in the batch of the win.
    fn write_with_the_win(&mut self, leader: NodeId, cx: &mut Cx<'_, Self>) {
        if self.flavor.clients == Clients::ManyWriters {
            let batch = self.writers.batch(leader, self.flavor.mutant, cx);
            if batch.is_empty() {
                self.drain_node(leader, cx);
            } else {
                self.propose_batch(leader, batch, cx);
            }
        } else {
            self.write_at(leader, cx);
        }
    }

    /// The writers' clocks: each request whose timeout ran out goes again
    /// to a leader, in every phase of the walk.
    fn tick_writers(&mut self, cx: &mut Cx<'_, Self>) {
        if self.flavor.clients != Clients::ManyWriters {
            return;
        }
        let Some(leader) = self.pick_leader(cx) else {
            return;
        };
        let batch = self.writers.tick(leader, self.flavor.mutant);
        if !batch.is_empty() {
            self.propose_batch(leader, batch, cx);
        }
    }

    /// Propose `batch` at `leader`, with a column and a delegation the walk
    /// draws.
    fn propose_batch(&mut self, leader: NodeId, batch: Vec<Request>, cx: &mut Cx<'_, Self>) {
        let delegation = match cx.rng().below(10) {
            0..=5 => Delegation::Auto,
            6..=7 if self.flavor.proxies > 0 => {
                Delegation::To(ProxyId(cx.rng().below(self.flavor.proxies)))
            }
            _ => Delegation::Colocated,
        };
        let column = match self.flavor.quorum {
            QuorumSystem::Grid { cols, .. } if cx.rng().chance(1, 3) => {
                Some(Self::index(cx.rng().below(cols as u64)))
            }
            _ => None,
        };
        let node = self.node_mut(leader).live.as_mut().expect("a leader is up");
        let result = node.propose_in(batch, column, delegation);
        sometimes!(
            column.is_some() && matches!(result, ProposeResult::Accepted(_)),
            reach::NAMED_COLUMN
        );
        self.drain_node(leader, cx);
    }

    fn claim(&mut self, cx: &mut Cx<'_, Self>) {
        let Some(leader) = self.pick_leader(cx) else {
            return;
        };
        let old = self
            .node(leader)
            .live
            .as_ref()
            .expect("a leader is up")
            .replica()
            .journal()
            .leader;
        self.next_uuid += 1;
        let new = LeaderUuid(self.next_uuid);
        self.next_claim += 1;
        let request = Request {
            client: CLAIMER,
            id: RequestId(self.next_claim),
            reply_to: paros_consensus::journal::ClientAddress::default(),
            op: Op::Control(Control::SetLeader {
                new: Some(new),
                old,
            }),
        };
        let node = self.node_mut(leader).live.as_mut().expect("a leader is up");
        let _ = node.propose(vec![request]);
        self.drain_node(leader, cx);
    }

    fn truncate(&mut self, cx: &mut Cx<'_, Self>) {
        let Some(leader) = self.pick_leader(cx) else {
            return;
        };
        let node = self.node(leader).live.as_ref().expect("a leader is up");
        let journal = node.replica().journal();
        let Some(uuid) = journal.leader else {
            return;
        };
        let span = journal.next_seq.0.saturating_sub(journal.first_seq.0);
        let up_to = journal.first_seq.0 + cx.rng().below(span + 1);
        // The end the caller saw: from `first_seq` to one past the leader's
        // `next_seq`, so that a `seen` below `up_to`, equal to `up_to` and
        // past the end all occur.
        let seen = journal.first_seq.0 + cx.rng().below(span + 2);
        let node = self.node_mut(leader).live.as_mut().expect("a leader is up");
        let _ = node.propose(vec![Request::anonymous(Op::Control(Control::Truncate {
            leader: uuid,
            up_to: Seq(up_to),
            seen: Seq(seen),
        }))]);
        self.drain_node(leader, cx);
    }

    fn step_down(&mut self, cx: &mut Cx<'_, Self>) {
        let Some(leader) = self.pick_leader(cx) else {
            return;
        };
        self.node_mut(leader)
            .live
            .as_mut()
            .expect("a leader is up")
            .step_down();
        self.drain_node(leader, cx);
    }

    /// A node that does not lead campaigns while a leader stands. With
    /// [`Cluster::deafens`], the leader it deposes may go on leading for a
    /// while and learn the new leader's decisions. A retiring walk prefers
    /// a node whose belief is older than the newest reconfiguration asked.
    pub(super) fn usurp(&mut self, cx: &mut Cx<'_, Self>) {
        if self.leaders().is_empty() {
            return;
        }
        let others: Vec<NodeId> = self
            .nodes
            .iter()
            .filter(|s| s.live.as_ref().is_some_and(|node| !node.is_leader()))
            .map(|s| s.id)
            .collect();
        // A retiring walk prefers a node that has not heard the newest
        // reconfiguration the operator asked for: its belief still names a
        // node that this reconfiguration leaves out. Its campaign registers
        // that belief, and once the operator retires the node, each
        // matchmaker that holds it retired refuses a re-ask
        // (`MatchRefusal::Retired`). On its own clock, a node seldom
        // campaigns in that short window.
        let stale: Vec<NodeId> = match self.asked.last() {
            Some((_, newest)) if self.flavor.steer == Steer::Retiring => others
                .iter()
                .copied()
                .filter(|id| {
                    self.node(*id).live.as_ref().is_some_and(|node| {
                        node.acceptors()
                            .members()
                            .iter()
                            .any(|member| !newest.contains(member))
                    })
                })
                .collect(),
            _ => Vec::new(),
        };
        let pool = if stale.is_empty() { &others } else { &stale };
        let Some(&id) = cx.rng().pick(pool) else {
            return;
        };
        sometimes!(true, reach::USURPED);
        self.node_mut(id)
            .live
            .as_mut()
            .expect("a live node")
            .campaign();
        self.drain_node(id, cx);
    }

    /// The nodes that a steered reconfiguration of `leader` leaves out first,
    /// out of `members`. A lagging-reader walk moves away from the members
    /// whose pools lag: a quorum of the new configuration then chooses without
    /// them, while they still read on the old one. A slow-learners walk moves
    /// onto the leader and the nodes that hold the least of the log. An
    /// old-leader walk leaves the whole old side out.
    fn leaves_first(&self, leader: NodeId, members: &[NodeId]) -> Vec<NodeId> {
        match self.flavor.steer {
            Steer::LaggingReader if !self.unwarned_members().is_empty() => self.unwarned_members(),
            Steer::LaggingReader => self
                .node(leader)
                .live
                .as_ref()
                .expect("a leader is up")
                .acceptors()
                .members()
                .iter()
                .copied()
                .filter(|id| self.lags(*id))
                .collect(),
            Steer::SlowLearners => members
                .iter()
                .copied()
                .filter(|id| *id != leader && !self.slow_learners.contains_key(id))
                .collect(),
            Steer::OldLeader => members
                .iter()
                .copied()
                .filter(|id| self.on_the_old_side(*id))
                .collect(),
            _ => Vec::new(),
        }
    }

    /// A leader moves the journal to a configuration drawn from the
    /// pool: a round change at a new ballot (Matchmaker Paxos §4).
    fn reconfigure(&mut self, cx: &mut Cx<'_, Self>) {
        let Some(leader) = self.pick_leader(cx) else {
            return;
        };
        if self.flavor.steer == Steer::Reconfiguring && cx.rng().chance(1, 2) {
            self.reboot_a_voter(leader, cx);
        }
        let size = if self.cuts_an_old_side() {
            old_leader::MOVED_SIZE
        } else {
            Self::index(self.flavor.acceptors)
        };
        // The leader draws from the pool it knows.
        let node = self.node(leader).live.as_ref().expect("a leader is up");
        // A lagging-reader walk moves onto a late node once, and stays: the
        // lagging members keep reading on the configuration it left.
        let late_ids = self.late_ids();
        if self.flavor.steer == Steer::LaggingReader
            && node
                .acceptors()
                .members()
                .iter()
                .any(|m| late_ids.contains(m))
        {
            return;
        }
        // On a walk where a node may retire, the operator never names a
        // removed node id again.
        let retires = self.flavor.retires();
        let mut members: Vec<NodeId> = node
            .pool()
            .iter()
            .copied()
            .filter(|id| !retires || !self.removed.contains(id))
            .collect();
        if members.len() < size {
            return;
        }
        // A late node the leader admitted is a new machine: the operator
        // moves the journal onto it half of the time.
        let late: Vec<NodeId> = self
            .late_ids()
            .into_iter()
            .filter(|l| members.contains(l))
            .collect();
        let onto = cx
            .rng()
            .pick(&late)
            .copied()
            .filter(|_| self.flavor.steer == Steer::LaggingReader || cx.rng().chance(1, 2));
        let leaves_first = self.leaves_first(leader, &members);
        let onto = if self.flavor.steer == Steer::OldLeader {
            Some(leader)
        } else {
            onto
        };
        while members.len() > size {
            if let Some(i) = members.iter().position(|m| leaves_first.contains(m)) {
                members.remove(i);
                continue;
            }
            let out = Self::index(cx.rng().below(members.len() as u64));
            if Some(members[out]) != onto {
                members.remove(out);
            }
        }
        self.move_to(leader, members, cx);
    }

    /// A message to the place of replica `id`: to the replica, or to the former
    /// store of the place.
    fn deliver_to_replica(&mut self, id: NodeId, wire: Wire, cx: &mut Cx<'_, Self>) {
        let mut msg = match wire {
            Wire::Paxos(msg) => msg,
            Wire::FormerHolds(holds) => return self.hear_former(id, holds, cx),
            Wire::AskFormer(request) => return self.ask_former(id, request, cx),
            other => unreachable!("no party sends {other:?} to a replica"),
        };
        if tamper(self.flavor.mutant, &mut msg, true) {
            cx.record(ClusterEvent::Planted);
        }
        self.judge_jump_at(&format!("replica {}", id.0), &msg);
        let Some(replica) = self.replica_mut(id).live.as_mut() else {
            return;
        };
        replica.step(msg);
        self.drain_replica(id, cx);
    }

    /// A message to proxy leader `id`, unless the walk loses it or brings it
    /// later.
    fn deliver_to_proxy(&mut self, id: ProxyId, msg: Message, cx: &mut Cx<'_, Self>) {
        if self.lost_to_a_proxy(&msg) {
            return;
        }
        if self.lost_to_the_cut_proxy(id, &msg, cx) || self.goes_to_the_cut_column(&msg, cx) {
            return;
        }
        if let Some(msg) = self.hold_for_a_slow_proxy(id, msg, cx) {
            self.step_proxy(id, msg, cx);
        }
    }

    /// Proxy leader `id` steps `msg`, unless no such proxy runs.
    fn step_proxy(&mut self, id: ProxyId, mut msg: Message, cx: &mut Cx<'_, Self>) {
        let mutant = self.flavor.mutant;
        self.plant_pair_column(&mut msg, cx);
        let Some(proxy) = self.proxy_mut(id).live.as_mut() else {
            return;
        };
        let taught = taught_floor(&msg);
        if mutant == Some(Mutant::ProxyKeepsRound) && hide_floor(&mut msg, proxy) {
            cx.record(ClusterEvent::Planted);
        }
        proxy.step(msg);
        judge_forgotten(proxy, id, taught);
        self.drain_proxy(id, cx);
    }

    /// `leader` moves the journal to `members`: the ballot of the move, when it
    /// started.
    fn move_to(
        &mut self,
        leader: NodeId,
        members: Vec<NodeId>,
        cx: &mut Cx<'_, Self>,
    ) -> Option<Ballot> {
        let mut config = AcceptorConfig::new(members, self.flavor.quorum).with_counts(
            Self::index(self.flavor.proxies),
            Self::index(self.flavor.replicas),
        );
        if let Some(f) = self.flavor.failures {
            config = config.with_failures(f);
        }
        let node = self.node(leader).live.as_ref().expect("a leader is up");
        let named: BTreeSet<NodeId> = node
            .acceptors()
            .members()
            .iter()
            .copied()
            .chain(self.asked.iter().flat_map(|(_, m)| m.iter().copied()))
            .collect();
        let node = self.node_mut(leader).live.as_mut().expect("a leader is up");
        let result = node.reconfigure(&config);
        sometimes!(
            matches!(result, ReconfigureResult::Started(_)),
            reach::RECONFIGURED
        );
        let refused = result == ReconfigureResult::Refused(ReconfigureRefusal::Retired);
        self.judge_refused(leader, &config, refused);
        let started = match result {
            ReconfigureResult::Started(ballot) => {
                self.removed
                    .extend(named.into_iter().filter(|id| !config.contains(*id)));
                self.asked.push((ballot, config.members().to_vec()));
                self.hold_back(leader, &config, cx);
                for (_, left) in self
                    .slow_learners
                    .iter_mut()
                    .filter(|(id, _)| config.contains(**id))
                {
                    left.get_or_insert(SLOW_LEARN_TICKS);
                }
                Some(ballot)
            }
            ReconfigureResult::Refused(_) | ReconfigureResult::NotLeader(_) => None,
        };
        self.drain_node(leader, cx);
        started
    }

    /// [`Steer::SlowLearners`]: a slow learner (a spare node) has a slow
    /// disk too. Before the calm, a beat that passed the network's checks
    /// waits, at one in two, for the node's next message, up to
    /// [`QUEUED_BEATS`] beats; that message steps them first, in one batch,
    /// as a driver steps the beats that queued behind its disk. A crash of
    /// the node drops its queue, as the driver's memory.
    fn queues_a_beat(&mut self, id: NodeId, msg: &Message, cx: &mut Cx<'_, Self>) -> bool {
        if !matches!(msg, Message::Heartbeat { .. }) {
            return false;
        }
        if self.flavor.steer != Steer::SlowLearners
            || self.calmed
            || !self.slow_learners.contains_key(&id)
        {
            return false;
        }
        let queued = self.queued_beats.entry(id).or_default();
        if queued.len() >= QUEUED_BEATS || !cx.rng().chance(1, 2) {
            return false;
        }
        queued.push(msg.clone());
        true
    }

    /// Whether the network loses `envelope`, which would teach a chosen
    /// slot to a slow learner ([`Steer::SlowLearners`],
    /// [`Steer::BehindReplicas`], [`Steer::SeatedAgain`],
    /// [`Steer::Compacting`]).
    fn learns_slowly(&self, envelope: &Envelope) -> bool {
        matches!(envelope.to, Party::Node(id) | Party::Replica(id) if self.slow_learners.contains_key(&id))
            && matches!(
                envelope.msg,
                Wire::Paxos(
                    Message::Commit { .. }
                        | Message::CatchUpResponse { .. }
                        | Message::TrimmedTo { .. }
                )
            )
    }

    /// [`Steer::Retiring`]: at half the operator's reconfigurations before
    /// the settle rounds, the network loses every message to one member of
    /// `config`, the new configuration, that does not lead (it hears nothing; what it sends still goes out), so it
    /// keeps the configuration it stores while the
    /// reconfiguration and the retirement of a node it left out go on.
    /// Once the operator retires a node that it still names, the cut ends and the node
    /// campaigns at once (`Cluster::held_back_campaigns`): its campaign
    /// names the retired node, and each matchmaker that holds the node
    /// retired refuses it. The journal controller's rule 1b then gives the
    /// node a registered configuration (`Order::Adopt`). A
    /// node otherwise hears the new configuration within a beat, and a
    /// retirement needs a floor and a check first.
    fn hold_back(&mut self, leader: NodeId, config: &AcceptorConfig, cx: &mut Cx<'_, Self>) {
        if self.flavor.steer != Steer::Retiring
            || cx.phase() == Phase::Settle
            || self.held_back.is_some()
            || !cx.rng().chance(1, 2)
        {
            return;
        }
        let others: Vec<NodeId> = self
            .nodes
            .iter()
            .filter(|site| site.id != leader && config.contains(site.id) && site.live.is_some())
            .map(|site| site.id)
            .collect();
        self.held_back = cx.rng().pick(&others).copied();
    }

    /// The end of a [`Cluster::hold_back`] cut: the operator retired node
    /// `retired`, which the configuration of the node held back still names, so
    /// that node hears again and campaigns at once. The retirement of another
    /// node ends no cut: the matchmakers would take the campaign. Its round is
    /// [`LOST_CAMPAIGNS`] above each ballot of the cell, as after a long cut, so
    /// no beat of a leader reaches it.
    pub(super) fn held_back_campaigns(&mut self, retired: NodeId, cx: &mut Cx<'_, Self>) {
        let held = self.held_back.filter(|id| {
            let node = self.node(*id).live.as_ref();
            node.is_some_and(|node| !node.is_leader() && node.feedback().campaign.contains(retired))
        });
        let Some(id) = held else {
            return;
        };
        self.held_back = None;
        let nodes = self.nodes.iter().filter_map(|site| site.live.as_ref());
        let highest = nodes.map(ColocatedNode::ballot).max();
        let mut highest = highest.expect("the node held back runs");
        highest.round += LOST_CAMPAIGNS;
        let node = self.node_mut(id).live.as_mut().expect("a live node");
        node.campaign_above(highest);
        self.drain_node(id, cx);
    }

    /// [`Steer::Reconfiguring`]: a member of the leader's configuration
    /// that holds a vote above its chosen prefix reboots as the operator
    /// moves the journal. The new round's Phase 1 then asks the old
    /// configuration while that vote is still open, so a restart that lost
    /// it shows in a promise. A crash keeps what an fsync covered. The node
    /// boots again at once, so the move leaves no node down: like the
    /// operator's other moves it may come in the quiet phase, which still
    /// heals.
    fn reboot_a_voter(&mut self, leader: NodeId, cx: &mut Cx<'_, Self>) {
        let Some(node) = self.node(leader).live.as_ref() else {
            return;
        };
        let voters: Vec<NodeId> = node
            .acceptors()
            .members()
            .iter()
            .copied()
            .filter(|id| *id != leader && self.node(*id).live.is_some())
            .filter(|id| {
                let disk = &*self.node(*id).disk;
                let chosen = disk.hard_state().chosen_index;
                paros_consensus::Storage::last_slot(disk)
                    .is_some_and(|last| chosen.is_none_or(|c| last > c))
            })
            .collect();
        let Some(&id) = cx.rng().pick(&voters) else {
            return;
        };
        sometimes!(true, reach::VOTER_REBOOTED);
        self.crash_node(id, cx);
        cx.crashed(&Party::Node(id));
        self.boot_node(id, true, cx);
    }

    /// A matchmaker answers a registration: step, persist, reply.
    fn match_request(&mut self, id: MatchmakerId, request: MatchRequest, cx: &mut Cx<'_, Self>) {
        let site = self.matchmaker_mut(id);
        let Some(matchmaker) = site.live.as_mut() else {
            return;
        };
        let ballot = request.ballot;
        let held = matchmaker.registry().contains_key(&ballot);
        matchmaker.step(request);
        let holds = matchmaker.registry().contains_key(&ballot);
        site.persist();
        if holds && !held {
            let event = self.tracer.register(id, ballot);
            cx.record(event.expect("a new registration is a step"));
        }
        let site = self.matchmaker_mut(id);
        let replies = site.take_replies();
        self.note_retired(id);
        self.bind_registrations(id);
        for reply in replies {
            cx.send(Envelope {
                to: Party::Node(reply.to),
                msg: Wire::MatchReply(reply),
            });
        }
    }

    /// A matchmaker raises its GC watermark: persist, then ack.
    fn gc_request(&mut self, id: MatchmakerId, request: &GcRequest, cx: &mut Cx<'_, Self>) {
        let site = self.matchmaker_mut(id);
        let Some(ack) = site.gc(request) else {
            return;
        };
        sometimes!(ack.applied, reach::GC_ACKED);
        if ack.applied
            && let Some(event) = self.tracer.gc_ack(id, request.watermark)
        {
            cx.record(event);
        }
        cx.send(Envelope {
            to: Party::Node(request.from),
            msg: Wire::GcAck(ack),
        });
    }

    /// Every configuration a matchmaker holds is bound to its ballot in
    /// the ledger, before any vote at that ballot is judged.
    fn bind_registrations(&mut self, id: MatchmakerId) {
        let Some(matchmaker) = self.matchmaker(id).live.as_ref() else {
            return;
        };
        let bound: Vec<(paros_consensus::Ballot, Phase2Rule)> = matchmaker
            .registry()
            .iter()
            .map(|(ballot, registration)| {
                let config = &registration.config;
                (
                    *ballot,
                    Phase2Rule::new(config.members(), config.quorum_system()),
                )
            })
            .collect();
        for (ballot, rule) in bound {
            self.ledger.bind(ballot, &rule);
        }
    }
}

/// The client that writes the journal, as a pipelined writer does
/// (`docs/knowledge/concepts/writer-fence.md`): it writes under the uuid it
/// believes leads, at the next position it believes free, without waiting
/// for the answer of the write in front. A wrong belief is refused at
/// apply. A refusal at a wrong position names the journal's next position,
/// and the client continues from there. It also retries one of its last
/// writes unchanged under a new request id (the journal answers a
/// `Duplicate`), sends one of its last requests again with its own id (the
/// client table answers a `Repeat`, or drops a `Stale` one), and writes
/// under a superseded uuid on purpose.
#[derive(Debug, Default)]
struct Client {
    /// The next position the client believes free.
    next_seq: u64,
    /// The id of its last request.
    last_id: u64,
    /// The highest slot whose refusal the client learned from.
    heard: Option<Slot>,
    /// The client's last requests, oldest first.
    sent: Vec<Request>,
    /// A write of the current uuid was refused at a wrong position.
    gap_refused: bool,
}

impl Client {
    /// The next write, against the `journal` that the leader folds.
    fn write(
        &mut self,
        journal: &paros_consensus::journal::state::JournalState,
        cx: &mut Cx<'_, Cluster>,
    ) -> Request {
        let draw = cx.rng().below(10);
        // The same request again, from the fresh writes' share of the
        // draws: the retries keep their two in ten.
        if draw == 3
            && let Some(copy) = cx.rng().pick(&self.sent)
        {
            sometimes!(true, reach::RESENT);
            return copy.clone();
        }
        if draw < 2
            && let Some(retry) = cx.rng().pick(&self.sent)
        {
            sometimes!(true, reach::RETRY);
            let op = retry.op.clone();
            return self.request(op);
        }
        if draw == 2
            && let Some(current) = journal.leader.filter(|u| u.0 > 1)
        {
            // A writer that a later `SetLeader` superseded.
            let entry = Self::entry(LeaderUuid(current.0 - 1), journal.next_seq.0);
            return self.request(Op::Write(entry));
        }
        self.next_seq = self.next_seq.max(journal.next_seq.0);
        let entry = Self::entry(journal.leader.unwrap_or(LeaderUuid(1)), self.next_seq);
        self.next_seq += 1;
        let request = self.request(Op::Write(entry));
        if self.sent.len() == RETRY_WINDOW {
            self.sent.remove(0);
        }
        self.sent.push(request.clone());
        request
    }

    /// A new request of the client, with the next request id.
    fn request(&mut self, op: Op) -> Request {
        self.last_id += 1;
        Request {
            client: WRITER,
            id: RequestId(self.last_id),
            reply_to: paros_consensus::journal::ClientAddress::default(),
            op,
        }
    }

    /// One record whose bytes name its position: a retry carries the same.
    fn entry(leader: LeaderUuid, seq: u64) -> Entry {
        Entry {
            leader,
            seq: Seq(seq),
            records: vec![Value::from(seq.to_le_bytes().to_vec())],
        }
    }

    /// A party applied `entry` at `slot` with `outcome`. A refusal at a
    /// wrong position under the uuid in force names where the journal
    /// stands: the client continues from there, once per slot, so a late
    /// party's old refusal never moves it back.
    fn heard(&mut self, slot: Slot, entry: &Entry, outcome: &Outcome) {
        let Outcome::Refused(view) = outcome else {
            return;
        };
        if view.leader != Some(entry.leader) || entry.seq == view.next_seq {
            return;
        }
        self.gap_refused = true;
        if self.heard.is_none_or(|h| slot > h) {
            self.heard = Some(slot);
            self.next_seq = view.next_seq.0;
        }
    }
}

/// The bugs of `mutant` that the network plants in a message it delivers
/// (to a replica when `to_replica`).
fn tamper(mutant: Option<Mutant>, msg: &mut Message, to_replica: bool) -> bool {
    match (mutant, msg) {
        (Some(Mutant::CorruptCommit), Message::Commit { command, .. }) if to_replica => {
            *command = Command::single(Request::anonymous(Op::Write(Entry {
                leader: LeaderUuid(u128::MAX),
                seq: Seq(0),
                records: vec![Value::from(b"corrupt".to_vec())],
            })));
            true
        }
        (Some(Mutant::CorruptTrimJump), Message::TrimmedTo { state, .. }) => {
            state.next_seq = Seq(state.next_seq.0 + 1);
            true
        }
        (Some(Mutant::DropTrimTable), Message::TrimmedTo { state, .. }) => {
            state.clients.clear();
            true
        }
        (Some(Mutant::InflateNackFloor), Message::Nack { floor, .. }) => {
            *floor = Slot(floor.0 + 1);
            true
        }
        (
            Some(Mutant::FloorAsReport),
            Message::HeartbeatAck {
                floor: Some(floor),
                chosen_watermark,
                ..
            },
        ) if *floor > *chosen_watermark => {
            *chosen_watermark = *floor;
            true
        }
        _ => false,
    }
}

/// The ballot of `msg` and the first slot its leader does not know chosen, when
/// `msg` teaches a proxy both: a delegation or a beat.
fn taught_floor(msg: &Message) -> Option<(Ballot, Slot)> {
    match msg {
        Message::Accept { ballot, chosen, .. } => Some((*ballot, *chosen)),
        Message::Heartbeat { ballot, commit, .. } => {
            Some((*ballot, commit.map_or(Slot(0), |slot| Slot(slot.0 + 1))))
        }
        _ => None,
    }
}

/// [`PROXY_FORGETS`]: `proxy` stepped a message that taught `taught`. When the
/// ballot is the highest it heard and the floor reaches its watermark, no slot
/// below the floor is a round it holds open. Below a watermark that an earlier
/// leader taught, the round stays until the leader reaches that watermark.
fn judge_forgotten(proxy: &ProxyLeader, id: ProxyId, taught: Option<(Ballot, Slot)>) {
    let reached = |(ballot, floor): &(Ballot, Slot)| {
        *ballot == proxy.highest() && *floor >= proxy.watermark()
    };
    let Some((ballot, floor)) = taught.filter(reached) else {
        return;
    };
    let kept: Vec<_> = proxy
        .pending_rounds()
        .into_iter()
        .filter(|(slot, _)| *slot < floor)
        .collect();
    assert!(
        kept.is_empty(),
        "{PROXY_FORGETS}: proxy {} holds {kept:?}, and the leader at {ballot:?} knows every slot \
         below {} chosen",
        id.0,
        floor.0
    );
}

/// The [`Mutant::ProxyKeepsRound`] bug: `msg` loses a floor that does not move
/// the watermark of `proxy`. Whether it lost one.
fn hide_floor(msg: &mut Message, proxy: &ProxyLeader) -> bool {
    let Some((_, floor)) = taught_floor(msg) else {
        return false;
    };
    if floor == Slot(0) || floor > proxy.watermark() {
        return false;
    }
    match msg {
        Message::Accept { chosen, .. } => *chosen = Slot(0),
        Message::Heartbeat { commit, .. } => *commit = None,
        _ => return false,
    }
    true
}

/// Whether `op` seals the state below a floor of the learned log.
fn seals(op: &WriteOp) -> bool {
    matches!(op, WriteOp::Truncate { .. } | WriteOp::TrimmedTo { .. })
}

/// What the driver reads of a node before its batch: the tracer's view of
/// its leadership and campaign, and where a GC request goes.
struct Seen {
    /// The ballot it leads and its frontier. A new leader's frontier is one past the fence it opened its
    /// authority at (`try_become_leader`), before any allocation.
    leading: Option<(paros_consensus::Ballot, Slot)>,
    /// The slots a leader knows chosen below its frontier: its recovery
    /// skips them.
    known: Vec<(Slot, Cmd)>,
    /// The configurations of an open campaign (`H_b`), that a `Prepare`
    /// of the batch opens Phase 1 over, or the ones of a leader but its own.
    prior: Vec<Vec<NodeId>>,
    /// Whether a leader's move holds an open fence Phase 1.
    fenced: bool,
    set: Option<paros_consensus::membership::MatchmakerSet>,
}

impl Seen {
    fn of(node: &ColocatedNode, disk: &MemStorage) -> Self {
        let leading = node.is_leader().then(|| {
            let frontier = node.proposer().authority().fence().map_or(0, |s| s.0 + 1);
            (node.ballot(), Slot(frontier))
        });
        let known = leading.map_or_else(Vec::new, |(_, frontier)| {
            let old = window::old_records(node.replica(), disk);
            let old = old.iter().map(|(slot, command)| (*slot, command));
            old.chain(node.chosen_commands())
                .take_while(|(s, _)| *s < frontier)
                .map(|(s, command)| (s, Cmd::of(command)))
                .collect()
        });
        let members = |config: &AcceptorConfig| config.members().to_vec();
        let prior = match (node.proposer().election(), node.configs_in_force()) {
            (Some(election), _) => election.prior().iter().map(members).collect(),
            (None, Some((prior, _))) => prior.into_iter().map(members).collect(),
            (None, None) => Vec::new(),
        };
        Self {
            leading,
            known,
            prior,
            fenced: node.proposer().fence().is_some(),
            set: node.matchmaker_set().cloned(),
        }
    }
}

/// What a persisted batch of a node hands the tracer, beside its learns.
struct Traced<'a> {
    seen: Seen,
    writes: &'a [WriteOp],
    messages: &'a [(Audience, Message)],
    matchmaking: &'a [MatchRequest],
    gc: &'a [GcRequest],
    /// The slots the batch applied: a compaction in the same batch drops
    /// them from the chosen map before the tracer reads it.
    committed: &'a [Committed],
}

impl Traced<'_> {
    /// A batch that writes and sends nothing.
    fn empty(seen: Seen) -> Self {
        Self {
            seen,
            writes: &[],
            messages: &[],
            matchmaking: &[],
            gc: &[],
            committed: &[],
        }
    }
}

/// The bugs of `mutant` that rewrite the messages of a node's batch.
/// Returns whether a bug changed the batch.
fn plant(mutant: Option<Mutant>, batch: &mut Vec<(Audience, Message)>) -> bool {
    match mutant {
        Some(Mutant::HideVotes) => hide_votes(batch),
        Some(Mutant::HideWatermark) => hide_watermarks(batch),
        Some(Mutant::HideFaulty) => hide_faulty(batch),
        Some(Mutant::NoRecover) => {
            let before = batch.len();
            batch.retain(|(_, m)| !matches!(m, Message::Recover { .. }));
            batch.len() < before
        }
        _ => false,
    }
}

/// What a node's driver reads off the node before its batch, for the bug
/// it plants.
struct Known {
    /// The ballot of the node's belief.
    belief: Ballot,
    leads: bool,
}

impl Known {
    fn of(node: &paros_consensus::ColocatedNode) -> Self {
        Self {
            belief: node.acceptors_since(),
            leads: node.is_leader(),
        }
    }
}

/// The bug a node's driver plants on a batch from what the node knows:
/// [`Mutant::BeliefFence`] from its belief, [`Mutant::NoPull`] when it leads.
/// Returns whether the bug changed the batch.
fn plant_driver(
    mutant: Option<Mutant>,
    known: &Known,
    batch: &mut Vec<(Audience, Message)>,
) -> bool {
    match mutant {
        Some(Mutant::BeliefFence) => belief_fences(known.belief, batch),
        Some(Mutant::NoPull) if known.leads => {
            let before = batch.len();
            batch.retain(|(_, m)| !matches!(m, Message::CatchUpRequest { .. }));
            batch.len() < before
        }
        _ => false,
    }
}

/// The envelopes of a node's requests to the matchmakers.
fn to_matchmakers<'a>(
    matches: &'a [(MatchmakerId, MatchRequest)],
    gc: &'a [(MatchmakerId, GcRequest)],
) -> impl Iterator<Item = Envelope> + 'a {
    let matches = matches.iter().map(|(to, request)| Envelope {
        to: Party::Matchmaker(*to),
        msg: Wire::Match(request.clone()),
    });
    let gc = gc.iter().map(|(to, request)| Envelope {
        to: Party::Matchmaker(*to),
        msg: Wire::Gc(*request),
    });
    matches.chain(gc)
}

/// The FNV-1a digest of the `Debug` text of `batch`: every field of every
/// value the core put in it, in order.
fn digest_of(batch: &impl std::fmt::Debug) -> u64 {
    fnv1a(
        paros_consensus::types::FNV_OFFSET,
        format!("{batch:?}").as_bytes(),
    )
}

/// The matchmaking requests and the garbage-collection requests of one
/// batch, each with its matchmaker.
type MatchmakerRequests = (
    Vec<(MatchmakerId, MatchRequest)>,
    Vec<(MatchmakerId, GcRequest)>,
);

/// The requests of a batch to the matchmakers, split by kind: the
/// matchmaking requests, then the garbage-collection requests, each in the
/// order of the batch.
fn split_matchmakers(ready: &paros_consensus::Ready<'_>) -> MatchmakerRequests {
    let mut matches = Vec::new();
    let mut gc = Vec::new();
    for (to, request) in ready.to_matchmakers() {
        match request {
            ToMatchmaker::Match(request) => matches.push((to, request)),
            ToMatchmaker::Gc(request) => gc.push((to, request)),
            ToMatchmaker::Reconfigure(request) => {
                panic!("a node batch sends no handover request: {request:?}")
            }
        }
    }
    (matches, gc)
}

/// The applied slots of a batch as the digest reads them: one
/// `(slot, ballot, command, outcomes)` tuple each, so that a change of the
/// type that carries them leaves `tests/differential.txt` as it is.
fn committed_digest(committed: &[Committed]) -> Vec<(Slot, Ballot, &Command, &[Outcome])> {
    committed
        .iter()
        .map(|c| (c.slot, c.ballot, &c.command, c.outcomes.as_slice()))
        .collect()
}

/// The match requests of a batch, without their addressees.
fn requests_of(requests: &[(MatchmakerId, MatchRequest)]) -> Vec<MatchRequest> {
    requests
        .iter()
        .map(|(_, request)| request.clone())
        .collect()
}

/// The digest of one batch of node `id` ([`digest_of`]).
fn node_digest(id: NodeId, ready: &paros_consensus::Ready<'_>) -> u64 {
    let (matches, gc) = split_matchmakers(ready);
    digest_of(&(
        id,
        ready.writes(),
        ready.messages(),
        committed_digest(ready.committed()),
        ready.read_states(),
        ready.recovery_batch(),
        matches,
        gc,
    ))
}

/// The envelopes of one batch: each audience resolved to parties. A
/// `Learners` audience reaches the replicas too, as a deployment map
/// routes it.
fn route(
    messages: &[(Audience, Message)],
    pool: &[NodeId],
    me: Option<NodeId>,
    replicas: &[NodeId],
) -> Vec<Envelope> {
    let mut out = Vec::new();
    for (audience, msg) in messages {
        if let Some(proxy) = audience.proxy() {
            out.push(Envelope {
                to: Party::Proxy(proxy),
                msg: Wire::Paxos(msg.clone()),
            });
            continue;
        }
        // The deployment map puts each reader beside its host, at the
        // host's address (`cluster/readers.rs`).
        if let Some(reader) = audience.reader() {
            let host = readers::host_of(reader);
            out.push(Envelope {
                to: if replicas.contains(&host) {
                    Party::Replica(host)
                } else {
                    Party::Node(host)
                },
                msg: Wire::Paxos(msg.clone()),
            });
            continue;
        }
        if let Audience::Node(to) = audience
            && replicas.contains(to)
        {
            out.push(Envelope {
                to: Party::Replica(*to),
                msg: Wire::Paxos(msg.clone()),
            });
            continue;
        }
        let resolved = match me {
            Some(me) if pool.contains(&me) => audience.resolve(pool, me),
            _ => audience.resolve_from_proxy(pool),
        };
        out.extend(resolved.into_iter().map(|to| Envelope {
            to: Party::Node(to),
            msg: Wire::Paxos(msg.clone()),
        }));
        if *audience == Audience::Learners {
            out.extend(
                replicas
                    .iter()
                    .filter(|r| Some(**r) != me)
                    .map(|r| Envelope {
                        to: Party::Replica(*r),
                        msg: Wire::Paxos(msg.clone()),
                    }),
            );
        }
    }
    out
}

/// The [`Mutant::HideVotes`] bug: every `Promise` leaves with no vote.
fn hide_votes(batch: &mut [(Audience, Message)]) -> bool {
    let mut hid = false;
    for (_, message) in batch {
        if let Message::Promise { accepted, .. } = message {
            hid |= !accepted.is_empty();
            accepted.clear();
        }
    }
    hid
}

/// The [`Mutant::HideFaulty`] bug: every `Promise` leaves with no faulty
/// record.
fn hide_faulty(batch: &mut [(Audience, Message)]) -> bool {
    let mut hid = false;
    for (_, message) in batch {
        if let Message::Promise { faulty, .. } = message {
            hid |= !faulty.is_empty();
            faulty.clear();
        }
    }
    hid
}

/// The [`Mutant::HideWatermark`] bug: every `PreReadAck` says that its
/// sender never voted.
fn hide_watermarks(batch: &mut [(Audience, Message)]) -> bool {
    let mut hid = false;
    for (_, message) in batch {
        if let Message::PreReadAck { watermark, .. } = message {
            hid |= watermark.take().is_some();
        }
    }
    hid
}

/// The [`Mutant::CompactPastFold`] bug: every compaction drops the whole
/// chosen prefix, the slots that still hold records above `first_seq`
/// too. `chosen` is the disk's chosen index before the batch.
/// Returns whether the bug changed a write.
fn compact_past_fold(chosen: Option<Slot>, writes: &mut [WriteOp]) -> bool {
    let top = writes
        .iter()
        .filter_map(|op| match op {
            WriteOp::SetChosenIndex(slot) => Some(*slot),
            _ => None,
        })
        .chain(chosen)
        .max();
    let Some(top) = top else {
        return false;
    };
    let past = Slot(top.0 + 1);
    let mut moved = false;
    for op in writes {
        if let WriteOp::Truncate { first, .. } = op {
            moved |= *first < past;
            *first = (*first).max(past);
        }
    }
    moved
}

/// The [`Mutant::BeliefFence`] bug: every `PreReadAck` carries the
/// ballot of the sender's belief, `belief`, as its read fence, and not the
/// higher of its promise and its belief.
fn belief_fences(belief: Ballot, batch: &mut [(Audience, Message)]) -> bool {
    let mut moved = false;
    for (_, message) in batch {
        if let Message::PreReadAck {
            config_since: Some(fence),
            ..
        } = message
        {
            moved |= *fence != belief;
            *fence = belief;
        }
    }
    moved
}

/// The bugs of `mutant` that the driver plants in the envelopes `out` that
/// node `from` sends: [`Mutant::EarlyCommit`] and [`Mutant::TornFanout`].
fn plant_out(
    mutant: Option<Mutant>,
    out: &mut Vec<Envelope>,
    from: NodeId,
    pool: &[NodeId],
    replicas: &[NodeId],
) {
    if mutant == Some(Mutant::EarlyCommit) {
        out.extend(early_commits(out, from, pool, replicas));
    }
    if mutant == Some(Mutant::TornFanout) {
        tear_fanouts(out);
    }
}

/// The [`Mutant::TornFanout`] bug: each copy of an `Accept` after the
/// first carries a `Noop` in place of its command.
fn tear_fanouts(out: &mut [Envelope]) {
    let mut sent = BTreeSet::new();
    for envelope in out {
        if let Wire::Paxos(Message::Accept {
            ballot,
            slot,
            command,
            ..
        }) = &mut envelope.msg
            && !sent.insert((*slot, *ballot))
        {
            *command = Command::Noop;
        }
    }
}

/// The [`Mutant::EarlyCommit`] bug: a `Commit` for each `Accept` a node
/// sends, before any vote is counted.
fn early_commits(
    out: &[Envelope],
    from: NodeId,
    pool: &[NodeId],
    replicas: &[NodeId],
) -> Vec<Envelope> {
    let mut seen = BTreeSet::new();
    let mut forged = Vec::new();
    for envelope in out {
        if let Wire::Paxos(Message::Accept {
            ballot,
            slot,
            command,
            ..
        }) = &envelope.msg
            && seen.insert((*slot, command_fingerprint(command)))
        {
            let commit = Message::Commit {
                from: paros_consensus::contract::message::Party::Node(from),
                ballot: *ballot,
                slot: *slot,
                command: command.clone(),
            };
            forged.extend(route(
                &[(Audience::Learners, commit)],
                pool,
                Some(from),
                replicas,
            ));
        }
    }
    forged
}

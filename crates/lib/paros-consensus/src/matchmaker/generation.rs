//! The matchmaker's **generation machine** (#125): the five-step handover
//! that replaces one matchmaker set by the next, seen from the matchmaker
//! side.
//!
//! `Stop` freezes a generation and reports its registry, `Bootstrap` holds a
//! proposed successor's reconstruction durably, `DecreePrepare` and
//! `DecreeAccept` are this matchmaker's acceptor half of the single-decree
//! Paxos instance that *chooses* the successor, and `Chosen` is the learner
//! notification that records the chain link or activates the pending
//! bootstrap. The reconfigurer half — the proposer that drives all five — is
//! [`super::MatchmakerReconfigurer`].
//!
//! Every arm is fenced by generation and phase, and a refusal names what this
//! matchmaker knows so a stale or ahead reconfigurer can adopt or abort.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use super::{
    DecreeRecord, Matchmaker, MatchmakerPhase, MatchmakerWriteOp, PageTaken, PagedRegistry,
    PendingBootstrap, ReconfigureOutcome, ReconfigurePurpose, ReconfigureReply, ReconfigureRequest,
    Registration, RegistryPage, Transfer,
};
use crate::acceptor::{AcceptOutcome, Acceptor, PrepareOutcome};
use crate::contract::limits::BOOTSTRAP_TRANSFERS;
use crate::contract::write::AcceptorWrite;
use crate::membership::{MatchmakerGeneration, MatchmakerSet};
use crate::retained::RetainedWindow;
use crate::types::{Ballot, Slot};

/// The one slot a successor decree runs over: a matchmaker set is a single
/// value, chosen once per generation.
const DECREE_SLOT: Slot = Slot(0);

impl Matchmaker {
    /// Answer one reconfiguration message (the module doc's *Generations*).
    /// Every arm is fenced by generation and phase; a refusal names what this
    /// matchmaker knows so a stale or ahead reconfigurer can adopt or abort.
    ///
    /// # Panics
    ///
    /// If processing exposes a broken internal invariant.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(matchmaker = self.config.id.0, from = request.from.0)))]
    pub(crate) fn step_reconfigure(&mut self, request: ReconfigureRequest) {
        self.assert_invariants();
        let replies = self.pending_reconfigure_replies.len();
        let floor = self.hard_state.gc_watermark();
        let generation = self.hard_state.generation;
        let outcome = match request.purpose {
            ReconfigurePurpose::Stop {
                generation,
                from_ballot,
            } => self.on_stop(generation, from_ballot),
            ReconfigurePurpose::Bootstrap { set, page } => self.on_bootstrap_page(set, page),
            ReconfigurePurpose::DecreePrepare { generation, ballot } => {
                self.on_decree_prepare(generation, ballot)
            }
            ReconfigurePurpose::DecreeAccept {
                generation,
                ballot,
                successor,
            } => self.on_decree_accept(generation, ballot, successor),
            ReconfigurePurpose::Chosen {
                generation,
                successor,
            } => self.on_chosen(generation, &successor),
        };
        // One request, one reply in this matchmaker's name; a handover step
        // never lowers the watermark or the durable generation.
        self.pending_reconfigure_replies.push((
            request.from,
            ReconfigureReply {
                matchmaker: self.config.id,
                outcome,
            },
        ));
        assert!(
            self.pending_reconfigure_replies.len() == replies + 1,
            "every handover request is answered once"
        );
        assert!(
            self.hard_state.gc_watermark() >= floor,
            "a handover never lowers a watermark"
        );
        assert!(
            self.hard_state.generation >= generation,
            "a handover never moves a generation back"
        );
        self.assert_invariants();
    }

    /// The refusal every arm falls back to: what this matchmaker is, where it
    /// stands, and the successor it knows of.
    fn refusal(&self) -> ReconfigureOutcome {
        assert!(
            self.set().generation == self.hard_state.generation,
            "a refusal names the durable generation"
        );
        ReconfigureOutcome::Refused {
            current: self.set().clone(),
            phase: self.phase(),
            successor: self.hard_state.successor.clone(),
        }
    }

    /// Whether this matchmaker answers the handover of `generation`: the
    /// one it is active or frozen for. Every other request is refused.
    fn serves_handover_of(&self, generation: MatchmakerGeneration) -> bool {
        let serves = self.set().generation == generation
            && matches!(
                self.phase(),
                MatchmakerPhase::Active | MatchmakerPhase::Stopped
            );
        // Only a member of the replaced generation takes part in its handover.
        if serves {
            assert!(
                self.set().contains(self.config.id),
                "a handover member is in its set"
            );
        }
        serves
    }

    /// `StopA`: freeze `generation` (durably, before the answer leaves),
    /// and report the registry the successor is reconstructed from. A
    /// frozen registry never changes, so two reports of one member agree
    /// whenever they are asked. The stop names no target: each owner
    /// brings its own to the decree, which serializes the proposals.
    fn on_stop(
        &mut self,
        generation: MatchmakerGeneration,
        from_ballot: Option<Ballot>,
    ) -> ReconfigureOutcome {
        if !self.serves_handover_of(generation) {
            return self.refusal();
        }
        if self.phase() == MatchmakerPhase::Active {
            // The freeze, durable before the answer leaves: a matchmaker
            // that forgot it stopped and resumed registering would break
            // the reconstruction the successor rests on.
            self.freeze();
        }
        // A stopped generation registers nothing more, ever.
        assert!(
            self.phase() == MatchmakerPhase::Stopped,
            "a stop leaves the generation frozen"
        );
        ReconfigureOutcome::Stopped {
            generation,
            page: self
                .frozen_registry()
                .page(from_ballot, self.limits.registry_page),
            successor: self.hard_state.successor.clone(),
            decree_promised: self.hard_state.decree.promised,
        }
    }

    /// Take one page of a bootstrap of `set` (departure M16). The refusals
    /// of [`Self::bootstrap_refusal`] come first, on each page. A member that
    /// holds a bootstrap of `set` answers `Bootstrapped` and keeps no page.
    /// Else the page goes to the transfer of `(set, digest)` when it starts
    /// at the cursor of that transfer; the last page, once the rebuilt
    /// registry matches its digest, is held as today. Every other case
    /// answers the cursor this member holds.
    fn on_bootstrap_page(&mut self, set: MatchmakerSet, page: RegistryPage) -> ReconfigureOutcome {
        if let Some(refusal) = self.bootstrap_refusal(&set) {
            return refusal;
        }
        if self.hard_state.pending.iter().any(|p| p.set == set) {
            self.transfers.retain(|t| t.set != set);
            return ReconfigureOutcome::Bootstrapped { set };
        }
        let digest = page.digest;
        let index = self
            .transfers
            .iter()
            .position(|t| t.set == set && t.walk.digest() == digest);
        let held = index.map(|i| self.transfers[i].walk.clone());
        let (taken, walk) = PagedRegistry::take(held.as_ref(), page);
        let next_from_ballot = match taken {
            PageTaken::Whole(registry) => {
                self.transfers.retain(|t| t.set != set);
                return self.on_bootstrap(PendingBootstrap { set, registry });
            }
            PageTaken::Ignored => held.as_ref().and_then(PagedRegistry::next),
            PageTaken::Broken => {
                probe!(
                    reachable,
                    "matchmaker: a bootstrap whose pages do not match their digest starts again"
                );
                if let Some(i) = index {
                    self.transfers.remove(i);
                }
                None
            }
            PageTaken::More(next) => {
                let walk = walk.expect("a walk that asks a next page is kept");
                self.fed = self.fed.saturating_add(1);
                if let Some(i) = index {
                    self.transfers[i].walk = walk;
                    self.transfers[i].fed = self.fed;
                } else {
                    if self.transfers.len() >= BOOTSTRAP_TRANSFERS {
                        probe!(
                            reachable,
                            "matchmaker: a new bootstrap transfer takes the place of the one fed least recently"
                        );
                        let oldest = self
                            .transfers
                            .iter()
                            .enumerate()
                            .min_by_key(|(_, t)| t.fed)
                            .map(|(i, _)| i)
                            .expect("a full buffer holds a transfer");
                        self.transfers.remove(oldest);
                    }
                    self.transfers.push(Transfer {
                        set: set.clone(),
                        walk,
                        fed: self.fed,
                    });
                }
                Some(next)
            }
        };
        assert!(
            self.transfers.len() <= BOOTSTRAP_TRANSFERS,
            "a matchmaker keeps at most BOOTSTRAP_TRANSFERS transfers"
        );
        ReconfigureOutcome::BootstrapPaged {
            set,
            digest,
            next_from_ballot,
        }
    }

    /// The refusal of a bootstrap of `set`, or `None` when this member may
    /// hold one: its store keeps its identity mark, it is a member, the set
    /// moves it forward, and no other set of that generation is settled
    /// here.
    fn bootstrap_refusal(&mut self, set: &MatchmakerSet) -> Option<ReconfigureOutcome> {
        let current = self.set();
        let settled = self
            .hard_state
            .successor
            .as_ref()
            .is_some_and(|s| set.generation <= s.generation && set != s);
        // A store with no identity mark lost its contents (rule 1 of #1766
        // (matchmaker failure: one owner)): a late copy of a bootstrap must
        // never bring it back under its id with a stale registry.
        if !self.hard_state.formatted {
            probe!(
                reachable,
                "matchmaker: a store with no identity mark refuses a bootstrap"
            );
            return Some(self.refusal());
        }
        if !set.contains(self.config.id) || set.generation <= current.generation || settled {
            return Some(self.refusal());
        }
        None
    }

    /// Hold a proposed successor's reconstruction durably, pending its
    /// decree. A held bootstrap is never replaced (see [`PendingBootstrap`]
    /// for why two reconstructions may meet).
    fn on_bootstrap(&mut self, bootstrap: PendingBootstrap) -> ReconfigureOutcome {
        let current = self.set();
        let current_generation = current.generation;
        let set = bootstrap.set.clone();
        // `on_bootstrap_page` refused every page that `bootstrap_refusal`
        // refuses, and a walk rebuilt this registry from pages that each
        // held nothing below their watermark.
        assert!(
            bootstrap.registry.holds_nothing_below(),
            "a whole bootstrap holds nothing below its watermark"
        );
        // Keyed by the proposed set: two reconfigurers may bootstrap this
        // matchmaker into two different proposed successors of one
        // generation, and only the chosen one activates.
        let held = self
            .hard_state
            .pending
            .iter()
            .find(|p| p.set == set)
            .cloned();
        if held.is_none() {
            self.hard_state.pending.push(bootstrap);
            self.stage_scalars();
        }
        // The proposal is held exactly once, for the set it names, and a
        // held one is never replaced.
        assert!(
            self.hard_state
                .pending
                .iter()
                .filter(|p| p.set == set)
                .count()
                == 1,
            "a bootstrap is held once per proposed set"
        );
        if let Some(held) = held {
            assert!(
                self.hard_state.pending.contains(&held),
                "a held bootstrap is never replaced"
            );
        }
        assert!(
            set.generation > current_generation,
            "a bootstrap is for a later generation"
        );
        // Paired with the check at activation: every held reconstruction
        // is well-formed, so the one the decree chooses is too.
        assert!(
            self.hard_state
                .pending
                .iter()
                .all(|p| p.registry.holds_nothing_below()),
            "every held bootstrap holds nothing below its watermark"
        );
        ReconfigureOutcome::Bootstrapped { set }
    }

    /// This matchmaker's acceptor half of the successor decree, reconstructed
    /// over the durable record: the shared [`Acceptor`] role over a one-value
    /// log — slot zero, floor at zero, no tri-state (a lost decree vote is
    /// not repaired in place; the generation is replaced instead).
    fn decree_acceptor(&self) -> Acceptor<MatchmakerSet> {
        let records = self
            .hard_state
            .decree
            .vote
            .clone()
            .map_or_default(|vote| BTreeMap::from([(DECREE_SLOT, vote)]));
        let acceptor = Acceptor::new(
            self.hard_state.decree.promised,
            records,
            DECREE_SLOT,
            BTreeMap::new(),
        );
        // The decree's acceptor is exactly the durable decree record.
        assert!(
            acceptor.promised() == self.hard_state.decree.promised,
            "the decree acceptor holds the durable promise"
        );
        assert!(
            acceptor.record(DECREE_SLOT).cloned() == self.hard_state.decree.vote,
            "the decree acceptor holds the durable vote"
        );
        acceptor
    }

    /// Fold an acceptor whose voting moved back into the durable record, and
    /// stage the scalars that carry it. `writes` is the acceptor's own report
    /// that something durable changed: a matchmaker persists its scalars
    /// whole, so its batch carries one [`MatchmakerWriteOp::SetScalars`]
    /// rather than the role's two ops, and an empty report means there is
    /// nothing to persist.
    ///
    /// [`MatchmakerWriteOp::SetScalars`]: crate::matchmaker::MatchmakerWriteOp::SetScalars
    fn store_decree(
        &mut self,
        acceptor: &Acceptor<MatchmakerSet>,
        writes: &[AcceptorWrite<MatchmakerSet>],
    ) {
        if writes.is_empty() {
            return;
        }
        let promised = self.hard_state.decree.promised;
        self.hard_state.decree.promised = acceptor.promised();
        self.hard_state.decree.vote = acceptor.record(DECREE_SLOT).cloned();
        self.stage_scalars();
        // The decree promise is monotone, and a vote never outranks it.
        assert!(
            self.hard_state.decree.promised >= promised,
            "the decree promise never falls"
        );
        assert!(
            self.hard_state
                .decree
                .vote
                .as_ref()
                .is_none_or(|(b, _)| *b <= self.hard_state.decree.promised),
            "a decree vote never outranks the decree promise"
        );
    }

    /// Phase 1b of the successor decree.
    fn on_decree_prepare(
        &mut self,
        generation: MatchmakerGeneration,
        ballot: Ballot,
    ) -> ReconfigureOutcome {
        if !self.serves_handover_of(generation) {
            return self.refusal();
        }
        let mut acceptor = self.decree_acceptor();
        let mut writes = Vec::new();
        match acceptor.prepare(ballot, DECREE_SLOT, &mut writes) {
            // The floor is slot zero and so is the prepare, so a
            // below-floor refusal is not expressible here.
            PrepareOutcome::Promised { .. } => {
                let vote = acceptor.record(DECREE_SLOT).cloned();
                self.store_decree(&acceptor, &writes);
                assert!(
                    self.hard_state.decree.promised == ballot,
                    "a decree promise lands on the prepared ballot"
                );
                ReconfigureOutcome::Promised {
                    generation,
                    ballot,
                    vote,
                }
            }
            PrepareOutcome::Refused | PrepareOutcome::BelowFloor => {
                // The decree slot is the floor, so only a higher promise refuses.
                assert!(
                    acceptor.promised() > ballot,
                    "a decree Nack names a higher promise"
                );
                ReconfigureOutcome::Nacked {
                    generation,
                    ballot,
                    promised: acceptor.promised(),
                }
            }
        }
    }

    /// Phase 2b of the successor decree.
    fn on_decree_accept(
        &mut self,
        generation: MatchmakerGeneration,
        ballot: Ballot,
        successor: MatchmakerSet,
    ) -> ReconfigureOutcome {
        // A decree for `generation` chooses the set of the next one: a
        // proposal for another generation is not a value of this decree.
        if !self.serves_handover_of(generation) || successor.generation != generation.next() {
            return self.refusal();
        }
        let mut acceptor = self.decree_acceptor();
        let mut writes = Vec::new();
        match acceptor.admit(ballot, DECREE_SLOT) {
            // A vote is a promise too: the acceptor raises the promise
            // before it records, exactly as the log wiring does.
            AcceptOutcome::Admitted => {
                acceptor.set_promise(ballot, &mut writes);
                acceptor.record_accepted(DECREE_SLOT, ballot, successor, &mut writes);
                self.store_decree(&acceptor, &writes);
                // A decree vote raises the promise to its ballot first.
                assert!(
                    self.hard_state.decree.promised == ballot,
                    "a decree vote lands with the promise at its ballot"
                );
                assert!(
                    self.hard_state
                        .decree
                        .vote
                        .as_ref()
                        .is_some_and(|(b, _)| *b == ballot),
                    "a decree vote is recorded at its ballot"
                );
                ReconfigureOutcome::Accepted { generation, ballot }
            }
            AcceptOutcome::Refused | AcceptOutcome::BelowFloor => {
                assert!(
                    acceptor.promised() > ballot,
                    "a decree Nack names a higher promise"
                );
                ReconfigureOutcome::Nacked {
                    generation,
                    ballot,
                    promised: acceptor.promised(),
                }
            }
        }
    }

    /// The learner notification: record the chain link, activate a pending
    /// bootstrap, or refuse (see the *Trust boundary of `Chosen`* section of
    /// the module doc). **Idempotent for a member that already activated
    /// exactly this successor**: it answers `Learned { activated: false, at:
    /// successor.generation }` again, so a reconfigurer whose first
    /// `Learned` was lost can still count it toward the successor's quorum
    /// when its re-sent `Chosen` lands. Refusing there (as the fall-through
    /// arm did) named a `current` one generation above the one being
    /// replaced, which the reconfigurer read as *superseded* and aborted —
    /// after a single lost ack from an activated member the publication
    /// could never reach `Done`.
    fn on_chosen(
        &mut self,
        generation: MatchmakerGeneration,
        successor: &MatchmakerSet,
    ) -> ReconfigureOutcome {
        let current = self.set();
        let phase = self.phase();
        // A learner notification: the trust boundary is documented on
        // `ReconfigurePurpose::Chosen`.
        if successor.generation != generation.next() {
            self.refusal()
        } else if current == successor {
            // Already activated (or since frozen) exactly this successor: a
            // re-sent `Chosen` whose earlier `Learned` was lost. Nothing to
            // apply; answer what was answered before.
            ReconfigureOutcome::Learned {
                generation,
                activated: false,
                at: current.generation,
            }
        } else if self.serves_handover_of(generation) {
            if self
                .hard_state
                .successor
                .as_ref()
                .is_some_and(|recorded| recorded != successor)
            {
                // Two different successors for one generation: one of
                // the two publications is wrong. A learner cannot tell
                // which, but it can refuse to apply the second — the
                // refusal names the successor recorded, so the
                // contradiction reaches the sender (and any audit)
                // instead of disappearing into an ordinary `Learned`.
                self.refusal()
            } else {
                // A member of the succeeded generation: record the
                // chain link (freezing if it had not — once a
                // successor is chosen the generation is over), then
                // activate if it is also a member of the successor
                // holding its bootstrap.
                let mut changed = false;
                if self.hard_state.successor.is_none() {
                    if phase == MatchmakerPhase::Active {
                        self.freeze();
                    }
                    self.hard_state.successor = Some(successor.clone());
                    changed = true;
                }
                changed |= self.prune_settled_pending(successor);
                if changed {
                    self.stage_scalars();
                }
                let activated = self.activate(successor);
                // A learned successor is recorded (or already active here).
                if activated {
                    assert!(
                        self.set() == successor,
                        "an activated member serves the successor"
                    );
                } else {
                    assert!(
                        self.hard_state.successor.as_ref() == Some(successor),
                        "a member of the succeeded generation records the chain link"
                    );
                }
                ReconfigureOutcome::Learned {
                    generation,
                    activated,
                    at: self.set().generation,
                }
            }
        } else if successor.generation.cmp(&current.generation) == Ordering::Greater
            || matches!(phase, MatchmakerPhase::Inactive | MatchmakerPhase::Fresh)
        {
            // Not a member of the succeeded generation (a spare, or
            // frozen further back): only an activation can apply —
            // but the decision settles this matchmaker's losing
            // bootstraps either way.
            let pruned = self.prune_settled_pending(successor);
            let activated = self.activate(successor);
            if activated {
                assert!(
                    self.set() == successor,
                    "an activated spare serves the successor"
                );
                assert!(
                    self.phase() == MatchmakerPhase::Active,
                    "an activated spare is active"
                );
                ReconfigureOutcome::Learned {
                    generation,
                    activated,
                    at: self.set().generation,
                }
            } else {
                if pruned {
                    self.stage_scalars();
                }
                self.refusal()
            }
        } else {
            self.refusal()
        }
    }

    /// Freeze the current generation (durable before any reply).
    fn freeze(&mut self) {
        let set = self.set().clone();
        self.hard_state.generation = set.generation;
        self.hard_state.members = set.members().to_vec();
        self.hard_state.endpoints = set.endpoints().map(|(_, e)| e.clone()).collect();
        self.hard_state.phase = MatchmakerPhase::Stopped;
        self.refresh_set();
        self.stage_scalars();
        // The freeze changes the phase and nothing else about the set.
        assert!(self.set == set, "a freeze keeps the generation's set");
        assert!(
            self.phase() == MatchmakerPhase::Stopped,
            "a frozen generation is stopped"
        );
    }

    /// Activate `successor` if this matchmaker is one of its members holding
    /// its pending bootstrap and stands strictly below it: the reconstructed
    /// registry replaces the current one whole, the watermark becomes the
    /// reconstructed one (never lower than the one held — the
    /// maximum over a frozen quorum that this matchmaker, if it was in it,
    /// contributed to),
    /// the decree record resets for the new generation, and every pending
    /// bootstrap at or below the new generation is dropped.
    fn activate(&mut self, successor: &MatchmakerSet) -> bool {
        // A set is chosen only once every member of a quorum held its
        // bootstrap, and a held one is never replaced. A pending bootstrap
        // is always for a later set this matchmaker is a member of
        // (`assert_invariants`), so finding one is the whole test.
        let Some(index) = self
            .hard_state
            .pending
            .iter()
            .position(|p| p.set == *successor)
        else {
            return false;
        };
        assert!(
            successor.contains(self.config.id) && successor.generation > self.set().generation,
            "an activation moves a member of the successor forward"
        );
        // Paired with the refusal of `on_bootstrap`: only a store with its
        // identity mark holds a bootstrap, so only it activates.
        assert!(
            self.hard_state.formatted,
            "only a store with its identity mark activates"
        );
        let reconstructed = self.hard_state.pending.remove(index).registry;
        assert!(
            reconstructed.holds_nothing_below(),
            "an activation reads a well-formed reconstruction"
        );
        // The activated watermark is the maximum of the reconstructed one
        // and this matchmaker's own. Both are legitimate floors over the
        // reconstructed registry: the reconstructed one is the maximum over
        // a frozen quorum of `M_g`, and the local one was raised only by a
        // `GarbageA` whose leader had established the §3.5 preconditions —
        // "everything below `i` may be forgotten" is a fact about the
        // cluster, not about the matchmaker that happened to hear it first,
        // so applying it to the reconstruction forgets nothing a future
        // Phase 1 can need. What the local floor can never do is *add*
        // knowledge: the registry installed is exactly the reconstructed
        // history at or above the higher floor, and nothing else.
        let held = &mut self.hard_state.journal;
        let local = held.gc_watermark;
        let watermark = reconstructed.gc_watermark.max(local);
        // The retired nodes are the reconstructed ones, in place of this
        // member's own (#1002 (retire fence gaps)): a completed retirement
        // is in every frozen report, so the reconstruction holds it, and a
        // record of a check that did not complete stays behind
        // (`301b57d:specs/tla/handover-scalars/`, `named_keep`).
        held.retired.clone_from(&reconstructed.retired);
        // The member's own records are dropped: the registry is replaced
        // whole by the reconstructed history at or above the higher floor.
        let registrations: BTreeMap<Ballot, Registration> = reconstructed
            .history
            .into_iter()
            .filter(|(b, _)| *b >= watermark)
            .collect();
        assert!(
            watermark >= reconstructed.gc_watermark,
            "an activation never lowers the reconstructed watermark"
        );
        assert!(
            watermark >= local,
            "an activation never lowers its own watermark"
        );
        assert!(
            registrations.keys().all(|b| *b >= watermark),
            "an activated registry holds nothing below the activated watermark"
        );
        held.gc_watermark = watermark;
        self.hard_state.generation = successor.generation;
        self.hard_state.members = successor.members().to_vec();
        self.hard_state.endpoints = successor.endpoints().map(|(_, e)| e.clone()).collect();
        self.hard_state.phase = MatchmakerPhase::Active;
        self.hard_state.successor = None;
        // The prune dropped every other set of this generation, and the
        // successor's own transfers went when its bootstrap was held.
        assert!(
            self.transfers
                .iter()
                .all(|t| t.set.generation > successor.generation),
            "an activation finds no transfer at or below its generation"
        );
        self.hard_state.decree = DecreeRecord::default();
        // Every caller pruned the settled bootstraps first, and the
        // successor's own was taken above: what stays is for later sets.
        assert!(
            self.hard_state
                .pending
                .iter()
                .all(|p| p.set.generation > successor.generation),
            "an activation keeps only the bootstraps of later generations"
        );
        self.refresh_set();
        let installed = registrations.len();
        self.registry = RetainedWindow::new(registrations.clone(), watermark);
        // Paired with the write below and with the boot: the window in
        // memory is the registry the disk installs, on the same floor.
        assert!(
            self.registry.floor() == self.hard_state.gc_watermark(),
            "the activated window sits on the activated watermark"
        );
        assert!(
            self.registry.entries().len() == installed,
            "the activated window holds every installed registration"
        );
        // One write for the whole activation: a crash between "registry
        // replaced" and "scalars advanced" would boot a matchmaker answering
        // the wrong generation from the wrong registry.
        self.pending_writes
            .push(MatchmakerWriteOp::InstallRegistry {
                scalars: self.hard_state.clone(),
                registrations,
            });
        // The successor is active here, at its own generation, with no
        // successor of its own yet and a fresh decree.
        assert!(
            self.set() == successor,
            "an activation serves the successor set"
        );
        assert!(
            self.phase() == MatchmakerPhase::Active,
            "an activated generation is active"
        );
        assert!(
            self.hard_state.successor.is_none(),
            "a fresh generation has no successor"
        );
        true
    }

    /// Drop every pending bootstrap the chosen `successor` settles: a
    /// proposal at or below the successor's generation that is not the
    /// successor itself lost its decree and can never be activated. Keeping
    /// one is not free — the pending list holds a whole reconstructed
    /// registry per proposal and rides inside every later
    /// [`MatchmakerWriteOp::SetScalars`], so an unpruned loser makes every
    /// freeze, promise and vote of every later generation more expensive,
    /// forever. Returns whether anything was dropped.
    fn prune_settled_pending(&mut self, successor: &MatchmakerSet) -> bool {
        // A transfer of a set that can no longer be chosen goes with it.
        self.transfers
            .retain(|t| t.set.generation > successor.generation || t.set == *successor);
        let before = self.hard_state.pending.len();
        self.hard_state
            .pending
            .retain(|p| p.set.generation > successor.generation || p.set == *successor);
        // A decided generation keeps no losing bootstrap.
        assert!(
            self.hard_state
                .pending
                .iter()
                .filter(|p| p.set.generation == successor.generation)
                .all(|p| p.set == *successor),
            "a decided generation keeps only the chosen bootstrap"
        );
        assert!(
            self.hard_state.pending.len() <= before,
            "pruning only removes"
        );
        self.hard_state.pending.len() != before
    }

    /// Stage a whole-scalars write.
    pub(super) fn stage_scalars(&mut self) {
        let writes = self.pending_writes.len();
        self.pending_writes
            .push(MatchmakerWriteOp::SetScalars(self.hard_state.clone()));
        // The staged scalars are exactly the ones in memory.
        assert!(
            self.pending_writes.len() == writes + 1,
            "staging scalars is one write"
        );
        assert!(
            matches!(self.pending_writes.last(), Some(MatchmakerWriteOp::SetScalars(s)) if *s == self.hard_state),
            "the staged scalars are the scalars in memory"
        );
    }
}

-------------------------------- MODULE Node ---------------------------------
(***************************************************************************)
(* The implementation model of `ColocatedNode` (`paros-consensus`), at the *)
(* boundary of the code: one action is one step that a batch of a node, a  *)
(* matchmaker or a read replica makes durable (#1306 (trace specs extend   *)
(* the checked model)). Every trace spec of this folder extends this       *)
(* module and only binds the events of a walk of `consensus-sim` to its    *)
(* actions, so the spec that judges the code is the spec that TLC checks   *)
(* here on bounded instances (`checks.txt`).                               *)
(*                                                                         *)
(* The small models of the other folders each check one rule, as design    *)
(* tools. This model holds the rules of the log together, as the code      *)
(* runs them:                                                              *)
(*   - the log (`multi-paxos/`): Phase 1 from the first slot the owner     *)
(*     does not hold, the frontier, the recovery with the `Noop` gap fill, *)
(*     Phase 2, the learns, the records of a learn (`mark_chosen`), and a  *)
(*     restart that keeps the disk: the votes, and the learned log apart   *)
(*     from them (Compartmentalized Paxos §3.3: a replica learns);         *)
(*   - matchmaking (`matchmaker/`): a ballot selects a configuration,      *)
(*     registers it, and closes on a matchmaker quorum; Phase 1 needs a    *)
(*     quorum of every configuration of `H_b` but the ones that only       *)
(*     abandoned ballots registered (`Election::drop_abandoned`); Phase 2  *)
(*     is in `C_b`; the GC request of `node/gc.rs`, the GC acks, the       *)
(*     retirement on an effective floor, which is final. With              *)
(*     `Matchmaking = FALSE` every ballot runs on the configuration        *)
(*     `Static` and no matchmaker step is enabled (plain Multi-Paxos);     *)
(*   - the quorums of a configuration are the constants `P1Quorums` and    *)
(*     `P2Quorums`: majorities or a grid (`grid/`);                        *)
(*   - the compaction floor (`truncation/`): the journal fold is an input  *)
(*     (the replica's fold, slot by slot), a compaction holds the slots    *)
(*     below it and releases them by the fold, a trim jump goes to the     *)
(*     floor of a peer and moves no promise, and every step of the log     *)
(*     takes the floor guards;                                             *)
(*   - the faulty entries of CTRL (`truncation/`): a record that keeps its *)
(*     ballot and loses its value, a promise in pages, the tri-state tally *)
(*     of a win, the repair probe, and the fold hole a campaign starts at; *)
(*   - the read replica (`compartments/`): its learns, its walk in slot    *)
(*     order, its floor and its boot;                                      *)
(*   - the client reads (`reads/`): the read basis a node learns from a    *)
(*     won leadership, a round of a client reader on a won basis (or on    *)
(*     the static configuration of a plain deployment), the answers with   *)
(*     their read fence, the fold of an answer, and the read a node or a   *)
(*     replica serves once it holds every slot up to the index;            *)
(*   - the rounds of a proxy leader (`proxy_leader.rs`): the delegation of  *)
(*     a proposed round, the fan-out that opens the round (slot, ballot)   *)
(*     at the proxy (pending) when its ballot is not below the highest     *)
(*     one the proxy was handed, the `Commit` on a Phase-2 quorum of the   *)
(*     configuration of the round's ballot (done), a proxy crash, and the  *)
(*     leader's own `Accept` of a round it runs itself (`Direct`). The     *)
(*     code forgets a round below a watermark or of a lower ballot; the    *)
(*     model keeps it and may still decide it, which only adds behaviours; *)
(*   - the leadership: a leadership is a state of a node (`leads`,       *)
(*     `nxt`). A leader records every round it opens as its own vote       *)
(*     (`record_own_round`), so a restart reads its frontier from its      *)
(*     disk; a leader steps down for any cause (`StepDown`: a higher       *)
(*     promise, `CheckQuorum`, a beat, a `Nack`).                          *)
(*                                                                         *)
(* A message is never lost from `msgs`. A vote is a 2b message, so a       *)
(* restart, a compaction or a rotten record never unchooses a value.       *)
(*                                                                         *)
(* The rule constants: the first value of each is the rule of the code,    *)
(* each other value is a control that `checks.txt` shows TLC refuses.      *)
(*   Alloc       "frontier": fresh commands start at the frontier.         *)
(*               "prefix": they start at the campaign's first slot.        *)
(*               "held": a campaign starts at the first slot its owner     *)
(*               does not hold, below its acceptor floor.                  *)
(*   Pick        "highest": the recovery takes the highest reported vote.  *)
(*               "lowest": it takes the lowest.                            *)
(*   Phase1      "every": a Phase-1 quorum of each configuration of `H_b`. *)
(*               "own": a quorum of `C_b` alone.                           *)
(*   MatchCheck  TRUE: a matchmaker refuses a ballot below one it holds.   *)
(*   Gone        "won": a configuration leaves `H_b` only when the owner   *)
(*               of each of its ballots promised `b` and that ballot never *)
(*               won Phase 1. "any": it may leave whatever happened.       *)
(*   Gc          "learned": the GC request waits for a Phase-2 quorum of   *)
(*               `C_b` that holds the prefix below the frontier. "early":  *)
(*               it goes at the win.                                       *)
(*   Retire      "effective": a node retires above a floor that a          *)
(*               matchmaker quorum acked. "oneAck": one ack is enough, and *)
(*               a new ballot can hear a configuration that needs it.      *)
(*   FloorGuard  "nack": a promise asks from at or above the floor.        *)
(*               "ignore": it may ask from below.                          *)
(*   Release     "fold": the fold released the records below the floor.    *)
(*               "none": the floor ignores the fold.                       *)
(*   TrimPoint   "floor": a jump goes to a floor some peer holds. "any":   *)
(*               it goes anywhere.                                         *)
(*   Watermark   "floor": a read answer counts the floor. "votes": it      *)
(*               counts the retained votes only.                           *)
(*   Tally       "ctrl": a faulty report above the highest readable one    *)
(*               blocks a slot. "none": a faulty report counts as no vote. *)
(*   RecordAt    "chosen": a record keeps a value chosen at its ballot or  *)
(*               below. "any": it keeps any value.                         *)
(*   ReadCount   "quorum": a read is served on a Phase-1 quorum of the     *)
(*               answers of its round. "one": on one answer.               *)
(*   Fence       "promise": a read answer's fence is at or above the       *)
(*               promise, or none on a plain deployment. "none": it is     *)
(*               any ballot, or none. Its control needs a read on a        *)
(*               configuration that a move left behind: no instance of     *)
(*               this model that ends within the time of a CI job reaches  *)
(*               it, so `reads/` checks the rule (`ack_no_ballot`).        *)
(*   Hold        "decide": no slot is learned at a ballot of a move before *)
(*               its fence Phase 1 is covered (the decision hold of        *)
(*               `proposer/fence.rs`). "none": a control.                  *)
(* `Moves`: TRUE when a leader may move to the next ballot, if it owns it,  *)
(* with no Phase 1 (MMP §4.4, #1780 (Phase 1 bypassing)).                  *)
(* The rules of a proxy (`proxy-leader/` has the same controls):           *)
(*   Judge       "carried": a proxy decides a round over the configuration *)
(*               of the round's ballot, which its delegation carried.      *)
(*               "belief": over the configuration of the highest ballot it *)
(*               was handed.                                               *)
(*   Count       "quorum": a proxy decides on a Phase-2 quorum. "short":   *)
(*               one vote short of it.                                     *)
(* `Learners` are the nodes that learn and keep records of a learn: every  *)
(* node in a trace; a check may leave out a node that owns no ballot.      *)
(* Bounds of a check (a trace sets each from its events): `Restarts`, the  *)
(* restarts; `Faults`, the rotten records; `MaxPos`, the positions of the  *)
(* fold; `Paged`, TRUE when a promise may come in pages; `Floors`, TRUE    *)
(* when nodes compact and jump; `Points`, TRUE when nodes raise their      *)
(* acceptor floor to the point the learners hold (with `Floors`);          *)
(* `Proxies`, the proxy leaders, and                                       *)
(* `Crashes`, their crashes; `StepDowns`, TRUE when a leader may step     *)
(* down; `Reads`, TRUE when nodes learn read bases and                     *)
(* parties apply writes.                                                   *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, Sequences

CONSTANTS Acceptors, Learners, Commands, Noop, NB, NS, Owner,
          Matchmaking, Static, Configs, Matchmakers,
          P1Quorums(_), P2Quorums(_),
          Replicas, Ctxs,
          Restarts, Faults, MaxPos, Paged, Floors, Proxies, Crashes, StepDowns, Reads,
          Alloc, Pick, Phase1, MatchCheck, Gone, Gc, Retire,
          FloorGuard, Release, TrimPoint, Watermark, Tally, RecordAt,
          ReadCount, Fence,
          Judge, Count, Moves, Hold, Points

Ballots == 1..NB
Slots == 0..(NS - 1)
Values == Commands \cup {Noop}
None == "none"
Lost == "lost"

ASSUME Noop \notin Commands /\ Lost \notin Values /\ None \notin Values
ASSUME Owner \in [Ballots -> Acceptors] /\ Learners \subseteq Acceptors
ASSUME Matchmaking \in BOOLEAN /\ Paged \in BOOLEAN /\ MatchCheck \in BOOLEAN
ASSUME Floors \in BOOLEAN /\ StepDowns \in BOOLEAN /\ Reads \in BOOLEAN
ASSUME Crashes \in Nat
ASSUME Static \subseteq Acceptors /\ \A c \in Configs : c # {} /\ c \subseteq Acceptors
ASSUME Alloc \in {"frontier", "prefix", "held"}
ASSUME Pick \in {"highest", "lowest"}
ASSUME Phase1 \in {"every", "own"}
ASSUME Gone \in {"won", "any"}
ASSUME Gc \in {"learned", "early"}
ASSUME Retire \in {"effective", "oneAck"}
ASSUME FloorGuard \in {"nack", "ignore"}
ASSUME Release \in {"fold", "none"}
ASSUME TrimPoint \in {"floor", "any"}
ASSUME Watermark \in {"floor", "votes"}
ASSUME Tally \in {"ctrl", "none"}
ASSUME RecordAt \in {"chosen", "any"}
ASSUME ReadCount \in {"quorum", "one"}
ASSUME Fence \in {"promise", "none"}
ASSUME Judge \in {"carried", "belief"}
ASSUME Count \in {"quorum", "short"}
ASSUME Points \in BOOLEAN

Vote == [bal : 0..NB, val : Values \cup {None, Lost}]
NoVote == [bal |-> 0, val |-> None]
NoBasis == [bal |-> 0, fence |-> -1]
NoRead == [state |-> "none", at |-> None, b |-> 0, fence |-> -1, snap |-> -1,
           answers |-> {}, index |-> -1, held |-> -1]
NoRound == [st |-> "none", val |-> None]
EmptyRounds == [s \in Slots |-> [b \in Ballots |-> NoRound]]

Maj(S) == {Q \in SUBSET S : 2 * Cardinality(Q) > Cardinality(S)}
MQuorums == Maj(Matchmakers)
Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y

VARIABLES
  \* The log.
  prom,     \* node: its promise
  vote,     \* node: its record of each slot
  learned,  \* node: the value it learned at each slot
  phase,    \* ballot: "idle", "p1", "fence" (a move), "p2" (won) or "dead"
  front,    \* ballot: the frontier its Phase 1 derived
  won,      \* the ballots whose Phase 1 won
  msgs,     \* every message sent: 1a, 1b, 2a, 2b, ga, gb, del, commit
  restarts, \* how many restarts happened
  \* Leadership.
  leads,    \* node: the ballot it exercises as leader (0: none)
  nxt,      \* node: its allocator frontier, kept on a step down
  \* The proxy leaders.
  pbal,     \* proxy: the highest ballot it was handed (`Judge = "belief"`)
  round,    \* proxy: its round of each slot and ballot: none, pending, done
  crashes,  \* how many proxy crashes happened
  \* Matchmaking.
  cfg,      \* ballot: its configuration, {} before it selects one
  reg,      \* matchmaker: its registrations, <<ballot, configuration>>
  wm,       \* matchmaker: its GC watermark
  answers,  \* ballot: the matchmakers' answers, [mm, hist, w]
  matched,  \* ballot: TRUE once its matchmaking closed
  hist,     \* ballot: H_b, the configurations of its Phase 1
  retired,  \* the nodes that retired
  \* The compaction floor and CTRL.
  floor,    \* node: the first slot of its learned log (its trim point)
  afloor,   \* node: its acceptor floor, the first slot it holds a vote of
  reported, \* node: the highest watermark it reported durable
  rreported, \* replica: the highest watermark it reported durable
  fold,     \* the fold of the slots 0..Len(fold)-1: [high, first]
  rotted,   \* node: the slots of its prefix that a boot read faulty
  hole,     \* node: the slot its fold stops at (-1: none)
  faults,   \* how many records rotted
  \* The read replica.
  rlearned, \* replica: the value it holds at each slot
  rnext,    \* replica: the next slot its walk folds
  rfloor,   \* replica: the first slot it holds
  \* The client reads.
  rbasis,   \* node: the ballot and the fence of its read basis
  racks,    \* the answers the acceptors sent: [acc, ctx, wm, fence]
  rds,      \* read token: a round of a client reader
  acked     \* the highest slot whose write completed (-1: none)

logVars == <<prom, vote, learned, phase, front, won, msgs, restarts>>
leadVars == <<leads, nxt>>
proxyVars == <<pbal, round, crashes>>
mmVars == <<cfg, reg, wm, answers, matched, hist, retired>>
\* The acceptor floor and the reports of the floor point.
pointVars == <<afloor, reported, rreported>>
floorVars == <<floor, pointVars, fold, rotted, hole, faults>>
repVars == <<rlearned, rnext, rfloor>>
readVars == <<rbasis, racks, rds, acked>>
vars == <<logVars, leadVars, proxyVars, mmVars, floorVars, repVars, readVars>>

Entry == Ballots \X Configs

TypeOK ==
  /\ prom \in [Acceptors -> 0..NB]
  /\ vote \in [Acceptors -> [Slots -> Vote]]
  /\ learned \in [Acceptors -> [Slots -> Values \cup {None}]]
  /\ phase \in [Ballots -> {"idle", "p1", "fence", "p2", "dead"}]
  /\ front \in [Ballots -> 0..NS]
  /\ won \subseteq Ballots
  /\ restarts \in 0..Restarts
  /\ leads \in [Acceptors -> 0..NB]
  /\ nxt \in [Acceptors -> 0..NS]
  /\ pbal \in [Proxies -> 0..NB]
  /\ round \in [Proxies -> [Slots -> [Ballots ->
                 [st : {"none", "pending", "done"}, val : Values \cup {None}]]]]
  /\ crashes \in 0..Crashes
  /\ cfg \in [Ballots -> SUBSET Acceptors]
  /\ reg \in [Matchmakers -> SUBSET Entry]
  /\ wm \in [Matchmakers -> 0..NB]
  /\ matched \in [Ballots -> BOOLEAN]
  /\ hist \in [Ballots -> SUBSET SUBSET Acceptors]
  /\ retired \subseteq Acceptors
  /\ floor \in [Acceptors -> 0..NS]
  /\ afloor \in [Acceptors -> 0..NS]
  /\ reported \in [Acceptors -> 0..NS]
  /\ rreported \in [Replicas -> 0..NS]
  /\ rotted \in [Acceptors -> SUBSET Slots]
  /\ hole \in [Acceptors -> -1..(NS - 1)]
  /\ faults \in 0..Faults
  /\ rlearned \in [Replicas -> [Slots -> Values \cup {None}]]
  /\ rnext \in [Replicas -> 0..NS]
  /\ rfloor \in [Replicas -> 0..NS]
  /\ rbasis \in [Acceptors -> [bal : 0..NB, fence : -1..NS]]
  /\ acked \in -1..(NS - 1)

Init ==
  /\ prom = [a \in Acceptors |-> 0]
  /\ vote = [a \in Acceptors |-> [s \in Slots |-> NoVote]]
  /\ learned = [a \in Acceptors |-> [s \in Slots |-> None]]
  /\ phase = [b \in Ballots |-> "idle"]
  /\ front = [b \in Ballots |-> 0]
  /\ won = {}
  /\ msgs = {}
  /\ restarts = 0
  /\ leads = [a \in Acceptors |-> 0]
  /\ nxt = [a \in Acceptors |-> 0]
  /\ pbal = [p \in Proxies |-> 0]
  /\ round = [p \in Proxies |-> EmptyRounds]
  /\ crashes = 0
  /\ cfg = [b \in Ballots |-> IF Matchmaking THEN {} ELSE Static]
  /\ reg = [m \in Matchmakers |-> {}]
  /\ wm = [m \in Matchmakers |-> 0]
  /\ answers = [b \in Ballots |-> {}]
  /\ matched = [b \in Ballots |-> FALSE]
  /\ hist = [b \in Ballots |-> {}]
  /\ retired = {}
  /\ floor = [a \in Acceptors |-> 0]
  /\ afloor = [a \in Acceptors |-> 0]
  /\ reported = [a \in Acceptors |-> 0]
  /\ rreported = [r \in Replicas |-> 0]
  /\ fold = <<>>
  /\ rotted = [a \in Acceptors |-> {}]
  /\ hole = [a \in Acceptors |-> -1]
  /\ faults = 0
  /\ rlearned = [r \in Replicas |-> [s \in Slots |-> None]]
  /\ rnext = [r \in Replicas |-> 0]
  /\ rfloor = [r \in Replicas |-> 0]
  /\ rbasis = [n \in Acceptors |-> NoBasis]
  /\ racks = {}
  /\ rds = [c \in Ctxs |-> NoRead]
  /\ acked = -1

-----------------------------------------------------------------------------
(* What the steps read *)

\* A node that may take a step: it did not retire.
Live(a) == a \notin retired

\* Node n holds slot s: it learned it, or the slot is below its floor.
Holds(n, s) == s < floor[n] \/ learned[n][s] # None

\* The first slot node n does not hold (`first_unchosen`).
FirstUnheld(n) ==
  IF \A s \in Slots : Holds(n, s) THEN NS
  ELSE CHOOSE s \in Slots : ~Holds(n, s) /\ \A t \in Slots : t < s => Holds(n, t)

\* Where a campaign of node n starts: its acceptor floor, the floor point
\* it heard (`open_campaign`). A leader reads votes, not what its replica
\* learned (#1791 (C5 code)): below the floor the node holds no vote to ask
\* about, and at or above it a Phase 1 quorum reports every chosen value.
\* The control "held" starts at the first slot its replica does not hold
\* instead, below the floor.
From(n) ==
  LET held == IF hole[n] >= 0 THEN hole[n] ELSE FirstUnheld(n)
  IN IF Alloc = "held" THEN held ELSE afloor[n]

Readable(v) == v.bal > 0 /\ v.val # Lost
Faulty(v) == v.bal > 0 /\ v.val = Lost

\* A value is chosen at slot s and ballot b once a Phase-2 quorum of the
\* configuration of b voted for it at b.
ChosenAt(b, s, v) ==
  /\ cfg[b] # {}
  /\ \E Q \in P2Quorums(cfg[b]) :
       \A a \in Q : [type |-> "2b", acc |-> a, bal |-> b, slot |-> s, val |-> v] \in msgs
Chosen(s, v) == \E b \in Ballots : ChosenAt(b, s, v)
IsChosen(s) == \E v \in Values : Chosen(s, v)

\* The first slot of the campaign of ballot b.
CampaignFrom(b) == (CHOOSE m \in msgs : m.type = "1a" /\ m.bal = b).from

\* The history that the matchmaker answers S give: their union at or above
\* the watermark w.
UnionAt(S, w) == {e[2] : e \in {e \in UNION {r.hist : r \in S} : e[1] >= w}}

\* ... at or above the maximum watermark of the answers.
Union(S) == UnionAt(S, IF S = {} THEN 0 ELSE Max({r.w : r \in S}))

\* The watermarks a closing on the answers S may filter at: from the
\* maximum that the answers carried up to the maximum that their
\* matchmakers hold now, and never above b: a matchmaker refuses a ballot
\* below its watermark. It answers in pages, and a page computed after a
\* GC raise carries the raised watermark (`RegisteredPage::
\* gc_watermark`): what that page skips sits below a floor that a
\* matchmaker quorum holds, which no later ballot needs.
Watermarks(S, b) ==
  IF S = {} THEN {0}
  ELSE {x \in 0..b : Max({r.w : r \in S}) <= x /\ x <= Max({wm[r.mm] : r \in S})}

\* Ballot x never closes its matchmaking: it did not close, and the
\* matchmakers that answered it or can still answer it (they hold no
\* ballot above it and their watermark is not above it, `MatchCheck`)
\* make no quorum. Both sets only shrink, so this stays true. So x never prepares and
\* holds no vote. A campaign that closed on a quorum whose answers do not
\* name x sees this: each matchmaker of that quorum holds the campaign's
\* ballot and never answered x, and the others make no quorum.
NeverCloses(x) ==
  /\ MatchCheck
  /\ ~matched[x]
  /\ {r.mm : r \in answers[x]} \cup {m \in Matchmakers : wm[m] <= x /\ \A e \in reg[m] : e[1] <= x}
       \notin MQuorums

\* Configuration c of the history of ballot b that only abandoned ballots
\* registered, given the messages M: each such ballot x never closes its
\* matchmaking, or its owner promised b and x never won Phase 1. `Win` needs the owner's promise at
\* x, so x never wins once its owner promised b: x holds no vote and never
\* gets one. The owner reports it in its promise from a durable scalar
\* (`WriteOp::Phase2Opened`); `won` never shrinks, a restart included.
AbandonedIn(b, c, M) ==
  /\ Matchmaking
  /\ \/ Gone = "any"
     \/ \A r \in answers[b] : \A x \in {en[1] : en \in {en \in r.hist : en[2] = c}} :
          \/ NeverCloses(x)
          \/ /\ x \notin won
             /\ \E m \in M : m.type = "1b" /\ m.acc = Owner[x] /\ m.bal = b
Abandoned(b, c) == AbandonedIn(b, c, msgs)

\* The owners of the ballots that the matchmaker answers of ballot b name: a
\* candidate asks each of them too, for its owner testimony (`Gone`), a
\* member of a configuration of its history or not.
Owners(b) ==
  {Owner[x] : x \in {en[1] : en \in UNION {r.hist : r \in answers[b]}} \cap DOMAIN Owner}

\* The acceptors A hold a Phase-1 quorum for ballot b: of every
\* configuration of its history that is not abandoned.
Phase1Quorum(b, A) ==
  IF Phase1 = "own"
  THEN \E Q \in P1Quorums(cfg[b]) : Q \subseteq A
  ELSE \A c \in hist[b] : Abandoned(b, c) \/ \E Q \in P1Quorums(c) : Q \subseteq A

-----------------------------------------------------------------------------
(* Matchmaking *)

\* The owner of ballot b selects its configuration.
Select(b, c) ==
  /\ cfg[b] = {}
  /\ cfg' = [cfg EXCEPT ![b] = c]
  /\ UNCHANGED <<logVars, reg, wm, answers, matched, hist, retired, floorVars, repVars, readVars,
                 leadVars, proxyVars>>

\* Matchmaker m registers ballot b and answers with its registrations below
\* b. It refuses a configuration that names a retired node. With
\* `MatchCheck`, it also refuses a ballot at or below one it holds, and a
\* ballot below its watermark, as the code does. The skip of an abandoned
\* configuration (`NeverCloses`) needs both: a matchmaker that holds a
\* higher ballot, or a watermark above the skipped one, never registers it
\* later, also once a GC raise emptied its registry.
Register(m, b) ==
  /\ cfg[b] # {}
  /\ MatchCheck => ~\E e \in reg[m] : e[1] >= b
  /\ MatchCheck => b >= wm[m]
  /\ cfg[b] \cap retired = {}
  /\ reg' = [reg EXCEPT ![m] = @ \cup {<<b, cfg[b]>>}]
  /\ answers' = [answers EXCEPT ![b] = @ \cup
                   {[mm |-> m, hist |-> {e \in reg[m] : e[1] < b}, w |-> wm[m]]}]
  /\ UNCHANGED <<logVars, cfg, wm, matched, hist, retired, floorVars, repVars, readVars, leadVars,
                 proxyVars>>

-----------------------------------------------------------------------------
(* Phase 1 *)

\* The promise of node a at ballot b from slot f, whole.
PromiseMsg(a, b, f) ==
  [type |-> "1b", acc |-> a, bal |-> b, from |-> f, upto |-> NS,
   rep |-> [s \in Slots |-> IF s >= f THEN vote[a][s] ELSE NoVote]]

\* The owner of ballot b closes its matchmaking on a matchmaker quorum (with
\* matchmakers) and opens Phase 1 from where its campaign starts. It is its
\* own first acceptor. A leader that campaigns stops leading. The promise
\* of the owner is below b, so b did not start yet (`PromisedPhase`), and
\* its matchmaking did not close; a closed quorum of answers implies that b
\* selected its configuration (`AnsweredSelected`).
Prepare(b) ==
  LET o == Owner[b]
      f == From(o)
  IN /\ Live(o)
     /\ prom[o] < b
     /\ IF Matchmaking
        THEN /\ \E S \in SUBSET answers[b] :
                  /\ {r.mm : r \in S} \in MQuorums
                  /\ \E w \in Watermarks(S, b) : hist' = [hist EXCEPT ![b] = UnionAt(S, w)]
             /\ matched' = [matched EXCEPT ![b] = TRUE]
        ELSE /\ hist' = [hist EXCEPT ![b] = {Static}]
             /\ UNCHANGED matched
     /\ phase' = [phase EXCEPT ![b] = "p1"]
     /\ prom' = [prom EXCEPT ![o] = b]
     /\ msgs' = msgs \cup {[type |-> "1a", bal |-> b, from |-> f], PromiseMsg(o, b, f)}
     /\ leads' = [leads EXCEPT ![o] = 0]
     /\ UNCHANGED <<vote, learned, front, won, restarts, nxt, proxyVars, cfg, reg, wm, answers,
                    retired, floorVars, repVars, readVars>>

\* Node a sends a page of its promise of ballot b, with its records from
\* `lo` up to `hi` (`Limits::promise_page`; one page from `from` to `NS`
\* when promises are not paged). The first page answers the `1a` and
\* raises the promise; a continuation goes on from the end of a page before
\* it, at the same promise. Each answer so far is a 1b of its own. An
\* acceptor may answer again at the ballot it promised (`Acceptor::prepare`
\* re-affirms it). A page from past the first slot of the campaign that
\* goes on from no page answers a keep-alive (`Election::keep_alive_from`):
\* it raises the promise and sends nothing.
Page(a, b, lo, hi) ==
  LET first == IF [type |-> "1a", bal |-> b, from |-> lo] \in msgs /\ (prom[a] < b \/ (Paged /\ prom[a] = b))
               THEN {[type |-> "1b", acc |-> a, bal |-> b, from |-> lo, upto |-> lo,
                      rep |-> [s \in Slots |-> NoVote]]}
               ELSE {}
      cont == {m \in msgs : m.type = "1b" /\ m.acc = a /\ m.bal = b /\ m.upto = lo /\ prom[a] = b}
      Ext(m) == [m EXCEPT !.upto = hi,
                          !.rep = [s \in Slots |-> IF lo <= s /\ s < hi THEN vote[a][s] ELSE @[s]]]
  IN /\ Live(a)
     /\ Matchmaking => a \in UNION hist[b] \cup cfg[b] \cup Owners(b)
     /\ FloorGuard = "nack" => lo >= afloor[a]
     /\ lo <= hi /\ hi <= NS
     /\ ~Paged => hi = NS
     /\ \/ \E m \in first \cup cont : msgs' = msgs \cup {Ext(m)}
        \/ /\ Paged
           /\ \E m \in msgs : m.type = "1a" /\ m.bal = b /\ m.from < lo
           /\ prom[a] <= b
           /\ UNCHANGED msgs
     /\ prom' = [prom EXCEPT ![a] = b]
     /\ UNCHANGED <<vote, learned, phase, front, won, restarts, leadVars, proxyVars, mmVars,
                    floorVars, repVars, readVars>>

\* The answers of ballot b a tally may read: one for each acceptor.
PromiseSets(b) ==
  {S \in SUBSET {m \in msgs : m.type = "1b" /\ m.bal = b} :
     \A m, n \in S : m.acc = n.acc => m = n}

\* The acceptors whose answer in S is complete.
Complete(S) == {m.acc : m \in {n \in S : n.upto = NS}}

\* The readable vote of the promises S at slot s that the recovery takes:
\* the highest (the lowest with the control `Pick = "lowest"`).
Top(S, s) ==
  LET rep == {m \in S : Readable(m.rep[s])}
      Above(m, n) == IF Pick = "highest" THEN n.rep[s].bal <= m.rep[s].bal
                     ELSE m.rep[s].bal <= n.rep[s].bal
  IN IF rep = {} THEN NoVote ELSE (CHOOSE m \in rep : \A n \in rep : Above(m, n)).rep[s]

\* The tri-state tally of ballot b at slot s (`slot_decidable`): a complete
\* answer qualifies unless it is a faulty report above the highest readable
\* one, and the qualifying answers decide the slot when they hold a Phase-1
\* quorum.
Decidable(b, S, s) ==
  \/ Tally = "none"
  \/ ~\E m \in S : Faulty(m.rep[s])
  \/ Phase1Quorum(b, Complete({n \in S : ~(Faulty(n.rep[s]) /\ n.rep[s].bal > Top(S, s).bal)}))

\* One past the highest slot that the promises S report, faulty reports
\* too, never below `lo`.
Frontier(S, lo) ==
  LET h == {s \in Slots : s >= lo /\ \E m \in S : m.rep[s].bal > 0}
  IN IF h = {} THEN lo ELSE Max(h) + 1

\* The value ballot b proposes again at slot s: the vote the recovery takes,
\* or a `Noop` (the gap fill).
Refill(S, b, s) ==
  [type |-> "2a", bal |-> b, slot |-> s,
   val |-> IF Top(S, s).bal > 0 THEN Top(S, s).val ELSE Noop]

\* The owner of ballot b wins Phase 1 on the answers S: its own and those
\* of a Phase-1 quorum are complete. It proposes again each slot from the
\* campaign's first slot to the frontier that the tally decides; the others
\* go to the repair probe. A higher promise closed the campaign of an owner
\* that made one (`on_prepare`). The owner leads at b, from the frontier.
Win(b) ==
  /\ phase[b] = "p1"
  /\ Live(Owner[b])
  /\ prom[Owner[b]] = b
  /\ \E S \in PromiseSets(b) :
       LET acc == Complete(S)
           lo == CampaignFrom(b)
           f == Frontier(S, lo)
           open == {s \in lo..(f - 1) : ~Decidable(b, S, s)}
           fill == (lo..(f - 1)) \ open
       IN /\ Owner[b] \in acc
          /\ Phase1Quorum(b, acc)
          /\ front' = [front EXCEPT ![b] = f]
          /\ nxt' = [nxt EXCEPT ![Owner[b]] = IF Alloc = "prefix" THEN lo ELSE f]
          /\ msgs' = msgs \cup {Refill(S, b, s) : s \in fill}
  /\ phase' = [phase EXCEPT ![b] = "p2"]
  /\ won' = won \cup {b}
  /\ leads' = [leads EXCEPT ![Owner[b]] = b]
  /\ UNCHANGED <<prom, vote, learned, restarts, proxyVars, mmVars, floorVars, repVars, readVars>>

\* The promises of ballot b: a 1b, or a 2b, since an acceptor that voted at
\* b promised it (`on_accept`).
PromisedAt(b) ==
  {m.acc : m \in {n \in msgs : n.type \in {"1b", "2b"} /\ n.bal = b}}

\* A move (MMP §3.6 and §4.4, `ColocatedNode::bypass_phase1`): node o leads
\* ballot b - 1, owns b too, and no ballot lies between them. Its
\* leadership is settled: the fence Phase 1 of its last move is covered.
\* It closes the matchmaking of b on a matchmaker quorum, as `Prepare`
\* does, and leads b with no Phase 1: the Phase 1 of b - 1 reported every
\* vote below it, and b - 1 voted only what o proposed. Each slot o voted
\* at b - 1 and did not learn is proposed again at b with the same value
\* (the carry), and its own vote moves to b. The fence Phase 1 asks each
\* configuration of `H_b` to promise b, from the frontier. A slot that o
\* knows chosen (K) has no open round any more: it is not carried, whether
\* or not o learned it in order yet. The open rounds of o are its own votes
\* at b - 1: a leader records each round it opens, inside or outside the
\* configuration of its ballot (`OwnRecorded`), and its promise is b - 1.
MoveKnown(b, K) ==
  LET o == Owner[b]
      f == nxt[o]
      carried == {s \in Slots : vote[o][s].bal = b - 1 /\ learned[o][s] = None /\ s >= afloor[o]}
                   \ K
  IN /\ Moves
     /\ Matchmaking
     /\ b > 1
     /\ Owner[b - 1] = o
     /\ Live(o)
     /\ leads[o] = b - 1
     /\ prom[o] = b - 1
     /\ phase[b - 1] = "p2"
     /\ \E S \in SUBSET answers[b] :
          /\ {r.mm : r \in S} \in MQuorums
          /\ \E w \in Watermarks(S, b) : hist' = [hist EXCEPT ![b] = UnionAt(S, w)]
     /\ matched' = [matched EXCEPT ![b] = TRUE]
     /\ phase' = [phase EXCEPT ![b] = "fence"]
     /\ prom' = [prom EXCEPT ![o] = b]
     /\ vote' = [vote EXCEPT ![o] = [s \in Slots |-> IF s \in carried
                                                  THEN [bal |-> b, val |-> @[s].val] ELSE @[s]]]
     /\ msgs' = msgs \cup {[type |-> "1a", bal |-> b, from |-> f], PromiseMsg(o, b, f)}
                     \cup {[type |-> "2a", bal |-> b, slot |-> s, val |-> vote[o][s].val] :
                             s \in carried}
                     \cup {[type |-> "2b", acc |-> o, bal |-> b, slot |-> s, val |-> vote[o][s].val] :
                             s \in carried}
     /\ front' = [front EXCEPT ![b] = f]
     /\ won' = won \cup {b}
     /\ leads' = [leads EXCEPT ![o] = b]
     /\ UNCHANGED <<learned, restarts, nxt, proxyVars, cfg, reg, wm, answers, retired, floorVars,
                    repVars, readVars>>

\* The fence of ballot c is met: c is no move with an open fence, or a
\* Phase-1 quorum of each configuration of `H_c` but `C_c` promised a
\* ballot w above c (the Phase 1 of a later campaign), which a read on an
\* old basis meets as it meets the fence.
FenceMet(c) ==
  \/ phase[c] # "fence"
  \/ \E w \in Ballots :
       /\ w > c
       /\ \A x \in hist[c] \ {cfg[c]} : \E Q \in P1Quorums(x) : Q \subseteq PromisedAt(w)

\* A move, with any set of slots that its leader knows chosen.
MoveOn(b) ==
  \E K \in SUBSET {s \in Slots : IsChosen(s) /\ learned[Owner[b]][s] = None} : MoveKnown(b, K)

\* The fence Phase 1 of the move to b is covered: a Phase-1 quorum of each
\* configuration of `H_b` but `C_b` promised b. The decision hold ends.
Cover(b) ==
  /\ phase[b] = "fence"
  /\ \A c \in hist[b] \ {cfg[b]} : \E Q \in P1Quorums(c) : Q \subseteq PromisedAt(b)
  /\ phase' = [phase EXCEPT ![b] = "p2"]
  /\ UNCHANGED <<prom, vote, learned, front, won, msgs, restarts, leadVars, proxyVars, mmVars,
                 floorVars, repVars, readVars>>

-----------------------------------------------------------------------------
(* Phase 2 *)

\* The leader n records the round (b, v) that it opens at slot s as its own
\* vote (`record_own_round`), in the same write as the round, when its
\* promise p is still b (a leader that a higher promise passed records
\* nothing). It records the round in any column, and outside the
\* configuration of b too (`record_outside`): the code asserts the record
\* (`assert_leader_invariants`, `OwnRecorded`). The result is the vote of
\* slot s and the messages, as a record [v, m].
OwnRound(n, b, s, v, p) ==
  IF /\ p = b
     /\ s >= afloor[n]
  THEN [v |-> [bal |-> b, val |-> v],
        m |-> {[type |-> "2b", acc |-> n, bal |-> b, slot |-> s, val |-> v]}]
  ELSE [v |-> vote[n][s], m |-> {}]

\* The leader n of ballot b allocates its next slot to value v: a fresh
\* command, or a `Noop` (`fill_to_watermark` fills the log up to a read's
\* vote watermark). It records the round as its own vote.
Allocate(n, s, v) ==
  LET b == leads[n]
      own == OwnRound(n, b, s, v, prom[n])
  IN /\ b # 0
     /\ Live(n)
     /\ nxt[n] = s
     /\ nxt' = [nxt EXCEPT ![n] = s + 1]
     /\ vote' = [vote EXCEPT ![n][s] = own.v]
     /\ msgs' = msgs \cup {[type |-> "2a", bal |-> b, slot |-> s, val |-> v]} \cup own.m
     /\ UNCHANGED <<prom, learned, phase, front, won, restarts, leads, proxyVars, mmVars,
                    floorVars, repVars, readVars>>

\* The repair probe of ballot b decides slot s below the frontier that the
\* win left open: more answers of the same ballot decide it.
Probe(b, s, v) ==
  /\ leads[Owner[b]] = b
  /\ CampaignFrom(b) <= s /\ s < front[b]
  /\ ~\E m \in msgs : m.type = "2a" /\ m.bal = b /\ m.slot = s
  /\ \E S \in PromiseSets(b) :
       /\ Phase1Quorum(b, Complete(S))
       /\ Decidable(b, S, s)
       /\ Refill(S, b, s).val = v
  /\ msgs' = msgs \cup {[type |-> "2a", bal |-> b, slot |-> s, val |-> v]}
  /\ UNCHANGED <<prom, vote, learned, phase, front, won, restarts, leadVars, proxyVars, mmVars,
                 floorVars, repVars, readVars>>

\* Node a writes the record (b, v) at slot s. A member of `C_b`, or the
\* owner of b, which records its own round (`record_own_round`), votes: the
\* `Accept` is in `msgs`, the promise rises to b and a 2b goes out. A node
\* that `C_b` does not name writes the record only for a value chosen at b
\* or below (`mark_chosen` from a `Commit` of b): no vote, no 2b. A slot
\* below the acceptor floor takes no record (`AcceptOutcome::BelowFloor`).
Accept(a, b, s, v) ==
  LET r == [bal |-> b, val |-> v] IN
  /\ Live(a)
  /\ s >= afloor[a]
  /\ prom[a] <= b
  /\ vote' = [vote EXCEPT ![a][s] = r]
  /\ IF a \in cfg[b] \/ a = Owner[b]
     THEN /\ [type |-> "2a", bal |-> b, slot |-> s, val |-> v] \in msgs
          /\ prom' = [prom EXCEPT ![a] = b]
          /\ msgs' = msgs \cup {[type |-> "2b", acc |-> a, bal |-> b, slot |-> s, val |-> v]}
     ELSE /\ \E c \in 1..b : ChosenAt(c, s, v)
          /\ prom' = [prom EXCEPT ![a] = b]
          /\ UNCHANGED msgs
  /\ UNCHANGED <<learned, phase, front, won, restarts, leadVars, proxyVars, mmVars, floorVars,
                 repVars, readVars>>

-----------------------------------------------------------------------------
(* Learns, records and restarts *)

\* Node n keeps value v as its record of slot s at ballot b, below its
\* promise (`mark_chosen` keeps the ballot of the `Commit` or of the
\* catch-up that taught it the value). The value is chosen at b or below:
\* a later leader proposes the chosen value again at its own ballot, so a
\* node can learn it at that ballot before a quorum votes there. It is no
\* vote: it sends no 2b. The code also never lowers a recorded ballot
\* (`mark_chosen` keeps a held record of v at b or above); no check here
\* needs that rule, so the model leaves it out. The matchmaker GC fence
\* needs this record (`node/gc.rs`): it counts the learned prefix of a
\* Phase-2 quorum of `C_b` as votes a later Phase 1 of `C_b` finds.
Record(n, b, s, v) ==
  /\ n \in Learners
  /\ Live(n)
  /\ s >= afloor[n]
  /\ b < prom[n]
  /\ RecordAt = "chosen" => \E c \in 1..b : ChosenAt(c, s, v)
  /\ vote' = [vote EXCEPT ![n][s] = [bal |-> b, val |-> v]]
  /\ UNCHANGED <<prom, learned, phase, front, won, msgs, restarts, leadVars, proxyVars, mmVars,
                 floorVars, repVars, readVars>>

\* Node n learns that v is chosen at slot s: a `Commit` or a catch-up
\* taught it, and its chosen prefix grows by s; or n leads a ballot that a
\* Phase-2 quorum chose v at, above its prefix (the proposer's own tally). A slot below its
\* floor is not learned. It holds v as its record already: the record of a
\* learn reaches the disk in the same batch, before the learn
\* (`mark_chosen`). The learned record goes to the node's learned log,
\* apart from the votes (Compartmentalized Paxos §3.3: a replica learns).
\* Below its acceptor floor the node holds no record: it learns from a
\* `Commit` or a catch-up alone (`learn_chosen` writes no vote there).
\* With `Hold = "decide"`, v is chosen at a ballot whose fence is met (the
\* decision hold of a move).
Learn(n, s, v) ==
  /\ n \in Learners
  /\ Live(n)
  \* Each test is a value, so TLC does not branch on its witnesses.
  /\ Chosen(s, v) = TRUE
  /\ Hold = "decide" => \E c \in Ballots : ChosenAt(c, s, v) /\ FenceMet(c)
  /\ s >= afloor[n] => vote[n][s].val = v
  /\ learned' = [learned EXCEPT ![n][s] = v]
  /\ UNCHANGED <<prom, vote, phase, front, won, msgs, restarts, leadVars, proxyVars, mmVars,
                 floorVars, repVars, readVars>>

\* The frontier node n reads from its disk at a boot (`node/boot.rs`): one
\* past its highest vote or learned record, and at least its first slot not
\* held, and at least its acceptor floor.
BootFrontier(n, kept) ==
  LET voted == {s \in Slots : vote[n][s].bal > 0 \/ kept[s] # None}
      unheld == IF \A s \in Slots : s < floor[n] \/ kept[s] # None THEN NS
                ELSE CHOOSE s \in Slots : ~(s < floor[n] \/ kept[s] # None)
                                         /\ \A t \in Slots : t < s => t < floor[n] \/ kept[t] # None
  IN Max({afloor[n]} \cup IF voted = {} THEN {unheld} ELSE {Max(voted) + 1, unheld})

\* Node n boots again from its disk. The promise, the votes and the floors
\* are durable before any answer. A learned record and the chosen index are
\* relaxed writes (`MustSync::Relaxed`): the node boots on a durable prefix,
\* below `upto`, that it held, and learns again each learned record above
\* it that it reads back (`LearnedLog::boot`). A learned record above `upto`
\* that the crash lost, or that the boot reads faulty, is lost: the node no
\* longer knows its slot chosen, and learns it again. A report covers the
\* records below it: it leaves in a synced batch (`WriteOp::Report`), so no
\* crash loses them. Its campaigns die, it leads no ballot, and its
\* frontier comes from its disk. Its fold has no hole until a boot reads a
\* learned record faulty again (`RotLearned`), and its read basis ends. A
\* read of a client reader goes on: its reader is not the node.
Restart(n, upto, lost) ==
  LET kept == [s \in Slots |-> IF s \in lost THEN None ELSE learned[n][s]] IN
  /\ Live(n)
  /\ restarts < Restarts
  /\ \A s \in Slots : s < upto => Holds(n, s)
  /\ \A s \in lost : s >= upto /\ s >= reported[n] /\ learned[n][s] # None
  /\ restarts' = restarts + 1
  /\ learned' = [learned EXCEPT ![n] = kept]
  /\ phase' = [b \in Ballots |-> IF Owner[b] = n /\ phase[b] = "p1" THEN "dead" ELSE phase[b]]
  /\ leads' = [leads EXCEPT ![n] = 0]
  /\ nxt' = [nxt EXCEPT ![n] = BootFrontier(n, kept)]
  /\ rotted' = [rotted EXCEPT ![n] = {}]
  /\ hole' = [hole EXCEPT ![n] = -1]
  /\ rbasis' = [rbasis EXCEPT ![n] = NoBasis]
  /\ UNCHANGED <<prom, vote, front, won, msgs, proxyVars, mmVars, floor, pointVars, fold,
                 faults, repVars, racks, rds, acked>>

\* Leader n stops leading: a higher promise, `CheckQuorum`, a beat, a `Nack`
\* that a proxy relayed, or its driver (`step_down`). It keeps its frontier.
\* A retired node takes no step (`RetiredStill`).
StepDown(n) ==
  /\ StepDowns
  /\ Live(n)
  /\ leads' = [leads EXCEPT ![n] = 0]
  /\ UNCHANGED <<logVars, nxt, proxyVars, mmVars, floorVars, repVars, readVars>>

-----------------------------------------------------------------------------
(* The leadership *)

\* The value ballot b proposed at slot s, or None.
Proposed(b, s) ==
  IF \E m \in msgs : m.type = "2a" /\ m.bal = b /\ m.slot = s
  THEN (CHOOSE m \in msgs : m.type = "2a" /\ m.bal = b /\ m.slot = s).val
  ELSE None

\* A leader of ballot b, a node that exercises it.
Led(b) == \E n \in Acceptors : leads[n] = b

\* Leader n can exercise its ballot: no higher promise passed it.
Exercises(n) == leads[n] # 0 /\ prom[n] = leads[n]

-----------------------------------------------------------------------------
(* GC and retirement *)

\* The leader of ballot b asks the matchmakers to forget the ballots below
\* b (`node/gc.rs`): it won, and a Phase-2 quorum of `C_b` holds every slot
\* below the frontier of its Phase 1.
GcAsk(b) ==
  /\ Led(b)
  /\ phase[b] # "fence"
  /\ Gc = "learned" =>
       \E Q \in P2Quorums(cfg[b]) : \A a \in Q, s \in Slots : s < front[b] => Holds(a, s)
  /\ msgs' = msgs \cup {[type |-> "ga", bal |-> b]}
  /\ UNCHANGED <<prom, vote, learned, phase, front, won, restarts, leadVars, proxyVars, mmVars,
                 floorVars, repVars, readVars>>

\* Matchmaker m raises its watermark to b, forgets what is below, and acks.
GcAck(m, b) ==
  /\ [type |-> "ga", bal |-> b] \in msgs
  /\ LET w == IF b > wm[m] THEN b ELSE wm[m]
     IN /\ wm' = [wm EXCEPT ![m] = w]
        /\ reg' = [reg EXCEPT ![m] = {e \in @ : e[1] >= w}]
  /\ msgs' = msgs \cup {[type |-> "gb", mm |-> m, bal |-> b]}
  /\ UNCHANGED <<prom, vote, learned, phase, front, won, restarts, cfg, answers, matched, hist,
                 retired, floorVars, repVars, readVars, leadVars, proxyVars>>

\* The floors that a matchmaker quorum acked (one ack with the control).
Effective ==
  {f \in Ballots :
     IF Retire = "oneAck"
     THEN \E m \in Matchmakers : [type |-> "gb", mm |-> m, bal |-> f] \in msgs
     ELSE \E Q \in MQuorums : \A m \in Q : [type |-> "gb", mm |-> m, bal |-> f] \in msgs}

\* No registration at f or above names node a.
Unnamed(a, f) == \A m \in Matchmakers : \A e \in reg[m] : e[1] >= f => a \notin e[2]

\* The operator retires node a on an effective floor that no registration
\* at or above names (`ColocatedNode::may_retire`, `may_retire_heard`); it
\* shuts down and takes no step.
Shutdown(a) ==
  /\ \E f \in Effective : Unnamed(a, f)
  /\ retired' = retired \cup {a}
  /\ UNCHANGED <<logVars, cfg, reg, wm, answers, matched, hist, floorVars, repVars, readVars,
                 leadVars, proxyVars>>

-----------------------------------------------------------------------------
(* The proxy leaders *)

\* The leader of ballot b sends the `Accept` of its round at slot s to the
\* acceptors itself (`Delegation::Colocated`). The acceptors vote on the
\* round (`Accept`) and the leader decides it on its own tally (`Learn`).
Direct(b, s, v) ==
  /\ Led(b)
  /\ Proposed(b, s) = v
  /\ UNCHANGED vars

\* The leader of ballot b delegates its round at slot s to proxy p (an
\* `Accept` with `reply_to = Party::Proxy`). A driver may name any proxy.
\* A delegation of a ballot whose leader stepped down needs no rule here: a
\* proxy judges a round by its ballot, so only the trace binding asks for
\* the leader. A round of a move whose fence is open is never delegated: a
\* proxy does not hold its decision (`proxy_for`).
Delegate(b, s, p) ==
  /\ Proposed(b, s) # None
  /\ phase[b] # "fence"
  /\ msgs' = msgs \cup
       {[type |-> "del", bal |-> b, slot |-> s, val |-> Proposed(b, s), proxy |-> p]}
  /\ UNCHANGED <<prom, vote, learned, phase, front, won, restarts, leadVars, proxyVars, mmVars,
                 floorVars, repVars, readVars>>

\* Proxy p reads a delegation of the round (b, v) at slot s (`on_delegated`)
\* and fans the round's `Accept` out: the round is pending. A delegation
\* below the highest ballot p was handed, or a round it holds, pending or
\* done, changes nothing. The code forgets the rounds of lower ballots
\* here; the model keeps them (`Decide`).
Fanout(p, b, s, v) ==
  /\ [type |-> "del", bal |-> b, slot |-> s, val |-> v, proxy |-> p] \in msgs
  /\ b >= pbal[p]
  /\ round[p][s][b].st = "none"
  /\ pbal' = [pbal EXCEPT ![p] = b]
  /\ round' = [round EXCEPT ![p][s][b] = [st |-> "pending", val |-> v]]
  /\ UNCHANGED <<logVars, leadVars, crashes, mmVars, floorVars, repVars, readVars>>

\* The configuration over which proxy p judges its round of ballot b: the
\* configuration of b, which the delegation carried, or with the control
\* `Judge = "belief"` the configuration of the highest ballot p was handed.
JudgedCfg(p, b) == IF Judge = "carried" THEN cfg[b] ELSE cfg[pbal[p]]

\* The votes that a proxy counts as a decision of v at ballot b and slot s,
\* over configuration c: a Phase-2 quorum, or one vote short of it with the
\* control `Count = "short"`.
Counted(c, b, s, v) ==
  b > 0 /\ c # {} /\ \E Q \in P2Quorums(c) :
    LET Voted(a) == [type |-> "2b", acc |-> a, bal |-> b, slot |-> s, val |-> v] \in msgs
    IN IF Count = "quorum" THEN \A a \in Q : Voted(a)
       ELSE \E x \in Q : \A a \in Q \ {x} : Voted(a)

\* Proxy p decides its pending round of slot s at ballot b (`on_accepted`):
\* it sends the `Commit` and marks the round done. The code forgets a round
\* below the highest ballot p was handed and decides none; the model may
\* still decide it. That is more than the code does, so safety here holds
\* for the code too, and the control `Judge = "belief"` keeps a lower round
\* to judge over a later configuration.
Decide(p, s, b) ==
  LET r == round[p][s][b]
  IN /\ r.st = "pending"
     /\ Counted(JudgedCfg(p, b), b, s, r.val) = TRUE
     /\ round' = [round EXCEPT ![p][s][b] = [r EXCEPT !.st = "done"]]
     /\ msgs' = msgs \cup {[type |-> "commit", bal |-> b, slot |-> s, val |-> r.val]}
     /\ UNCHANGED <<prom, vote, learned, phase, front, won, restarts, leadVars, pbal,
                    crashes, mmVars, floorVars, repVars, readVars>>

\* Proxy p crashes and boots empty: it holds nothing durable (`ProxyReady`).
Crash(p) ==
  /\ crashes < Crashes
  /\ crashes' = crashes + 1
  /\ pbal' = [pbal EXCEPT ![p] = 0]
  /\ round' = [round EXCEPT ![p] = EmptyRounds]
  /\ UNCHANGED <<logVars, leadVars, mmVars, floorVars, repVars, readVars>>

-----------------------------------------------------------------------------
(* The compaction floor *)

F(s) == fold[s + 1]

\* The end of the records of the slots folded so far: `next_seq`.
NextSeq == Max({0} \cup {F(s).high : s \in 0..(Len(fold) - 1)})

\* The fold of slot s by the first party that applied it: the end of its
\* records (`high`, 0 for none) and `first_seq` after it. The records of a
\* slot end at or above `next_seq`, and `first_seq` never goes down nor past
\* `next_seq`. The fold is an input of this model: the replica's journal
\* fold.
Fold(s, high, first) ==
  /\ s = Len(fold)
  /\ IsChosen(s)
  /\ high = 0 \/ high >= NextSeq
  /\ first >= IF fold = <<>> THEN 0 ELSE F(Len(fold) - 1).first
  /\ first <= Max({NextSeq, high})
  /\ fold' = Append(fold, [high |-> high, first |-> first])
  /\ UNCHANGED <<logVars, leadVars, proxyVars, mmVars, floor, pointVars, rotted, hole, faults,
                 repVars, readVars>>

\* The fold released every record below floor f once node n folded each
\* slot it holds from 0 up to some t: they are below `first_seq` after t.
Released(n, f) ==
  \/ Release = "none"
  \/ /\ f <= Len(fold)
     /\ \E t \in Slots :
          /\ t < Len(fold)
          /\ \A u \in 0..t : Holds(n, u)
          /\ \A s \in 0..(f - 1) : F(s).high <= F(t).first

\* Node n moves its floor to f: it drops its learned values below f, and
\* its acceptor floor follows up to f: it drops its records below. The
\* floors reach the disk in the same write.
Raise(n, f) ==
  LET af == Max({afloor[n], f}) IN
  /\ floor' = [floor EXCEPT ![n] = f]
  /\ afloor' = [afloor EXCEPT ![n] = af]
  /\ vote' = [vote EXCEPT ![n] = [s \in Slots |-> IF s < af THEN NoVote ELSE @[s]]]
  /\ learned' = [learned EXCEPT ![n] = [s \in Slots |-> IF s < f THEN None ELSE @[s]]]
  /\ UNCHANGED <<prom, phase, front, won, msgs, restarts, leads, proxyVars, mmVars, reported,
                 rreported, fold, rotted, hole, faults, repVars, readVars>>

\* Node n compacts below f (`ColocatedNode::compact`). The code compacts
\* only below its chosen prefix. A floor that the fold released holds only
\* chosen slots whose records the journal dropped, so a compaction over a
\* slot the node does not hold is as safe as a trim jump there: that rule is
\* in the trace binding. The allocator frontier moves up to the acceptor
\* floor (`raise_acceptor_floor`).
Compact(n, f) ==
  /\ Live(n)
  /\ f > floor[n]
  /\ Released(n, f)
  /\ Raise(n, f)
  /\ nxt' = [nxt EXCEPT ![n] = IF @ < afloor'[n] THEN afloor'[n] ELSE @]

\* Node n jumps to the trim point f of a peer (`TrimmedTo`): some peer holds
\* a floor at least as high. The jump carries no ballot. The allocator
\* frontier of the node moves up to the trim point (`raise_next_slot`).
Trim(n, f) ==
  /\ Live(n)
  /\ f > floor[n]
  /\ TrimPoint = "floor" => \E p \in Acceptors : floor[p] >= f
  /\ Raise(n, f)
  /\ nxt' = [nxt EXCEPT ![n] = IF @ < f THEN f ELSE @]

\* A boot of node n reads its vote of slot s faulty (CTRL): the vote keeps
\* its ballot b and loses its value. The learned log does not change.
Rot(n, s, b) ==
  /\ Live(n)
  /\ faults < Faults
  /\ b > 0 /\ vote[n][s].bal = b
  /\ faults' = faults + 1
  /\ vote' = [vote EXCEPT ![n][s] = [bal |-> b, val |-> Lost]]
  /\ UNCHANGED <<prom, learned, phase, front, won, msgs, restarts, leadVars, proxyVars, mmVars,
                 floor, pointVars, fold, rotted, hole, repVars, readVars>>

\* A boot of node n reads its learned record of slot s faulty, inside the
\* prefix it boots on. The node keeps its chosen index over the slot; its
\* fold stops at the hole until a peer brings the value back.
RotLearned(n, s) ==
  /\ Live(n)
  /\ faults < Faults
  /\ learned[n][s] # None /\ s < FirstUnheld(n)
  /\ faults' = faults + 1
  /\ rotted' = [rotted EXCEPT ![n] = @ \cup {s}]
  /\ UNCHANGED <<logVars, leadVars, proxyVars, mmVars, floor, pointVars, fold, hole, repVars,
                 readVars>>

\* The fold of node n stops at slot s, a slot of its prefix that a boot read
\* faulty, or runs to the end (s = -1).
Hole(n, s) ==
  /\ \/ s = -1
     \/ s \in rotted[n] /\ s < FirstUnheld(n)
  /\ hole' = [hole EXCEPT ![n] = s]
  /\ UNCHANGED <<logVars, leadVars, proxyVars, mmVars, floor, pointVars, fold, rotted, faults,
                 repVars, readVars>>

-----------------------------------------------------------------------------
(* The floor point (Compartmentalized Paxos §3.3) *)

\* Configuration c still has a Phase-1 and a Phase-2 quorum once the
\* acceptors `dead` are lost.
Survives(c, dead) ==
  /\ \E q \in P1Quorums(c) : q \cap dead = {}
  /\ \E q \in P2Quorums(c) : q \cap dead = {}

\* f of configuration c as the code sets it (`AcceptorConfig::build`): one
\* when c survives the loss of any one acceptor, else zero.
FailuresOf(c) == IF \A a \in c : Survives(c, {a}) THEN 1 ELSE 0

\* The reports a floor point needs: f + 1, for the smallest f of the
\* configurations of the run.
Keep == 1 + Min({FailuresOf(c) : c \in Configs \cup {Static}})

\* The floor point: the highest slot that `Keep` learners reported durable
\* (`AcceptorConfig::floor_point`), or 0. The code counts the replica tier
\* of the configuration in force, or its members; the model counts every
\* learner, a looser bound that admits each trace of the code.
\* `replica-watermark/` checks that the f + 1 count keeps each slot.
FloorPoint ==
  LET Reached(w) == Cardinality({n \in Acceptors : reported[n] >= w})
                      + Cardinality({r \in Replicas : rreported[r] >= w}) >= Keep
  IN Max({0} \cup {w \in 1..NS : Reached(w)})

\* Node n reports watermark w on a beat answer: it holds every slot below
\* w and its fold has no hole below w. The report leaves in a synced batch
\* (`WriteOp::Report`), so the learned records below w survive a crash.
Report(n, w) ==
  /\ Live(n)
  /\ w \in 0..NS
  /\ \A s \in Slots : s < w => Holds(n, s)
  /\ hole[n] = -1 \/ w <= hole[n]
  /\ reported' = [reported EXCEPT ![n] = Max({@, w})]
  /\ UNCHANGED <<logVars, leadVars, proxyVars, mmVars, floor, afloor, rreported, fold, rotted,
                 hole, faults, repVars, readVars>>

\* Replica r holds slot s: it learned it, or the slot is below its floor.
RHolds(r, s) == s < rfloor[r] \/ rlearned[r][s] # None

\* Replica r reports watermark w. `Next` reports the slots its walk folded;
\* a trace that keeps the steps of the replica checks that it holds every
\* slot below w (`NodeTrace.tla`), and a trace that leaves them out takes
\* the report as it is: `FloorChosen` still judges the raise it allows.
RReport(r, w) ==
  /\ w \in 0..NS
  /\ rreported' = [rreported EXCEPT ![r] = Max({@, w})]
  /\ UNCHANGED <<logVars, leadVars, proxyVars, mmVars, floor, afloor, reported, fold, rotted, hole,
                 faults, repVars, readVars>>

\* Node n raises its acceptor floor to f: it drops its records below f.
\* Its learned log keeps its slots: it serves them to the learners that
\* lag. Its allocator frontier moves up to f.
RaiseVotes(n, f) ==
  /\ Live(n)
  /\ afloor[n] < f
  /\ afloor' = [afloor EXCEPT ![n] = f]
  /\ vote' = [vote EXCEPT ![n] = [s \in Slots |-> IF s < f THEN NoVote ELSE @[s]]]
  /\ nxt' = [nxt EXCEPT ![n] = IF @ < f THEN f ELSE @]
  /\ UNCHANGED <<prom, learned, phase, front, won, msgs, restarts, leads, proxyVars, mmVars,
                 floor, reported, rreported, fold, rotted, hole, faults, repVars, readVars>>

\* Node n raises its acceptor floor to f, at most the floor point that a
\* beat carried or that the leader computed (`raise_acceptor_floor`).
RaiseFloor(n, f) == f <= FloorPoint /\ RaiseVotes(n, f)

\* Node n raises its acceptor floor to the floor f that a `Nack` of m
\* carried (`on_nack`): a refused candidate asks again from a higher point
\* (`replica-watermark/`, `AskAgain`). An acceptor floor never goes down,
\* so a late `Nack` carries at most the floor of m now.
TaughtFloor(n, m, f) ==
  /\ afloor[m] >= f
  /\ RaiseVotes(n, f)

\* The point up to which some learner holds every slot, with no hole: what
\* a report would carry. `Next` raises the acceptor floor to it and keeps
\* no reports, so the reports cost no states; a trace names each report
\* (`Report`, `RaiseFloor`). A restart may lose the slots after the raise:
\* the model checks that the raise stays safe (`FloorChosen`), not that
\* the learners keep the slots (`replica-watermark/` checks that).
HeldPoint ==
  Max({0} \cup {IF hole[n] >= 0 THEN hole[n] ELSE FirstUnheld(n) : n \in Learners}
          \cup {rnext[r] : r \in Replicas})

-----------------------------------------------------------------------------
(* The read replica *)

\* Replica r holds the value chosen at slot s at ballot b
\* (`WriteOp::Learned`). It never votes and counts in no quorum.
RLearn(r, b, s, v) ==
  /\ ChosenAt(b, s, v)
  /\ s >= rfloor[r]
  /\ rlearned' = [rlearned EXCEPT ![r][s] = v]
  /\ UNCHANGED <<logVars, leadVars, proxyVars, mmVars, floorVars, rnext, rfloor, readVars>>

\* Replica r folds slot s: its walk is in slot order, on slots it holds.
RApply(r, s) ==
  /\ s = rnext[r]
  /\ RHolds(r, s)
  /\ rnext' = [rnext EXCEPT ![r] = s + 1]
  /\ UNCHANGED <<logVars, leadVars, proxyVars, mmVars, floorVars, rlearned, rfloor,
                 readVars>>

\* Replica r moves its floor to f, and its walk to f when it was below.
RRaise(r, f) ==
  /\ f > rfloor[r]
  /\ \A s \in Slots : s < f => IsChosen(s)
  /\ rfloor' = [rfloor EXCEPT ![r] = f]
  /\ rlearned' = [rlearned EXCEPT ![r] = [s \in Slots |-> IF s < f THEN None ELSE @[s]]]
  /\ rnext' = [rnext EXCEPT ![r] = IF @ < f THEN f ELSE @]
  /\ UNCHANGED <<logVars, leadVars, proxyVars, mmVars, floorVars, readVars>>

\* With the floors on, each record below floor f is below `first_seq` at a
\* slot below u that the journal folded (the release of `Released`).
RReleased(f, u) ==
  \/ ~Floors
  \/ Release = "none"
  \/ /\ f <= Len(fold)
     /\ \E t \in 0..(u - 1) : t < Len(fold) /\ \A s \in 0..(f - 1) : F(s).high <= F(t).first

\* Replica r compacts below a slot its walk folded.
RCompact(r, f) == f <= rnext[r] /\ RReleased(f, rnext[r]) /\ RRaise(r, f)

\* Replica r jumps to a trim point: the floor of a peer, which compacted by
\* the same rule, so the fold released each record below it.
RTrim(r, f) == RReleased(f, Len(fold)) /\ RRaise(r, f)

\* Replica r boots again and folds its prefix again from its disk: its walk
\* is at `from`, and it holds every slot below.
RBoot(r, from) ==
  /\ \A s \in Slots : s < from => RHolds(r, s)
  /\ rnext' = [rnext EXCEPT ![r] = from]
  /\ UNCHANGED <<logVars, leadVars, proxyVars, mmVars, floorVars, rlearned, rfloor, readVars>>

\* Read c closes: its reader drops the answers to it.
DropAnswers(c) == racks' = {k \in racks : k.ctx # c}

-----------------------------------------------------------------------------
(* The client reads *)

\* The highest slot at which node a holds a record (-1: none).
TopVote(a) == Max({s \in Slots : vote[a][s].bal > 0} \cup {-1})

\* The vote watermark of node a (`Acceptor::vote_watermark`): its last
\* record, or its acceptor floor minus 1 when it holds no record above it.
VoteWatermark(a) ==
  IF Watermark = "floor" /\ afloor[a] - 1 > TopVote(a) THEN afloor[a] - 1 ELSE TopVote(a)

\* The round c is open.
Open(c) == rds[c].state = "open"

\* Acceptor a answers read c with its vote watermark and its read fence, at
\* or above its promise (`PreReadAck`). Only an open read counts an answer:
\* an answer to a read that is not open (it closed, or a trace leaves out
\* the reader's steps) changes nothing.
\* A plain deployment sends no fence (-1): it never reconfigures.
ReadAck(a, c, fence) ==
  /\ Fence = "promise" => IF Matchmaking THEN fence >= prom[a] ELSE fence = -1
  /\ racks' = IF Open(c)
              THEN racks \cup {[acc |-> a, ctx |-> c, wm |-> VoteWatermark(a), fence |-> fence]}
              ELSE racks
  /\ UNCHANGED <<logVars, leadVars, proxyVars, mmVars, floorVars, repVars, rbasis, rds, acked>>

\* Node n learns the read basis of the leadership that won ballot b, with
\* its fence: one below the frontier of its Phase 1, whatever its promise.
\* The code moves a basis only forward; a basis of a lower ballot that won
\* is as safe to read on (the read fences of the answers end a round on
\* it), so that rule is in the trace binding.
Basis(n, b) ==
  /\ Reads
  /\ b \in won
  /\ rbasis' = [rbasis EXCEPT ![n] = [bal |-> b, fence |-> front[b] - 1]]
  /\ UNCHANGED <<logVars, leadVars, proxyVars, mmVars, floorVars, repVars, racks, rds, acked>>

\* The configuration a round on the basis of ballot b reads: the static
\* configuration on a plain deployment (b = 0).
ReadCfg(b) == IF b = 0 THEN Static ELSE cfg[b]

\* A client reader opens round c on the basis of ballot b: a leadership
\* that won, or the static configuration of a plain deployment. Any won
\* basis, however old, is safe to read on (`reads/`, `client_stale`): the
\* read fences of the answers end a round that a later leadership passed.
\* The reader is a client: it holds no promise and counts no own answer.
ReadStart(c, b) ==
  /\ Reads
  /\ rds[c].state = "none"
  /\ IF Matchmaking THEN b \in won ELSE b = 0
  /\ rds' = [rds EXCEPT ![c] =
               [NoRead EXCEPT !.state = "open", !.b = b,
                              !.fence = IF b = 0 THEN -1 ELSE front[b] - 1, !.snap = acked]]
  /\ UNCHANGED <<logVars, leadVars, proxyVars, mmVars, floorVars, repVars, rbasis, racks, acked>>

\* The answers of round q hold a Phase-1 quorum of its configuration.
Whole(q) ==
  IF ReadCount = "quorum"
  THEN \E Q \in P1Quorums(ReadCfg(q.b)) : Q \subseteq {x.acc : x \in q.answers}
  ELSE q.answers # {}

\* The reader of round c folds the answer of acceptor a. An answer whose
\* fence is above the basis ends the round; any other counts while the
\* answers hold no Phase-1 quorum yet. The code counts only the members of
\* the row it asked; an answer of another acceptor only raises the index,
\* so that rule is in the trace binding.
ReadFold(a, c) ==
  LET q == rds[c] IN
  /\ q.state = "open"
  /\ \E k \in racks :
       /\ k.acc = a /\ k.ctx = c
       /\ IF k.fence > q.b
          THEN /\ rds' = [rds EXCEPT ![c].state = "ended"]
               /\ DropAnswers(c)
          ELSE /\ ~Whole(q)
               /\ ~\E x \in q.answers : x.acc = a
               /\ rds' = [rds EXCEPT ![c].answers = @ \cup {[acc |-> a, wm |-> k.wm]}]
               /\ UNCHANGED racks
  /\ UNCHANGED <<logVars, leadVars, proxyVars, mmVars, floorVars, repVars, rbasis, acked>>

\* The highest slot up to which node or replica x holds every slot.
HeldUpTo(x) == IF x \in Replicas THEN rnext[x] - 1 ELSE FirstUnheld(x) - 1

\* Node or replica x serves the reads of round c (`Read<x, i>`): the
\* answers hold a Phase-1 quorum, and x holds every slot up to the index,
\* the maximum of the watermarks and the fence. A replica holds a slot its
\* walk folded. No promise is asked: safety is the round's.
ReadServe(x, c) ==
  LET q == rds[c]
      i == Max({x2.wm : x2 \in q.answers} \cup {q.fence})
  IN /\ q.state = "open"
     /\ Whole(q)
     /\ i <= HeldUpTo(x)
     /\ rds' = [rds EXCEPT ![c].state = "done", ![c].at = x, ![c].index = i,
                          ![c].held = HeldUpTo(x)]
     /\ DropAnswers(c)
     /\ UNCHANGED <<logVars, leadVars, proxyVars, mmVars, floorVars, repVars, rbasis, acked>>

\* A party applied every slot up to s: those writes completed. Some node or
\* replica holds each of them.
Applied(s) ==
  /\ s > acked
  /\ \A u \in 0..s : (\E n \in Acceptors : Holds(n, u)) \/ \E r \in Replicas : RHolds(r, u)
  /\ acked' = s
  /\ UNCHANGED <<logVars, leadVars, proxyVars, mmVars, floorVars, repVars, rbasis, racks, rds>>

-----------------------------------------------------------------------------

Next ==
  \/ Matchmaking /\ \E b \in Ballots, c \in Configs : Select(b, c)
  \/ \E m \in Matchmakers, b \in Ballots : Register(m, b) \/ GcAck(m, b)
  \/ \E b \in Ballots : Prepare(b) \/ Win(b) \/ MoveOn(b) \/ Cover(b)
  \/ Matchmaking /\ \E b \in Ballots : GcAsk(b)
  \/ \E a \in Acceptors, b \in Ballots, lo \in 0..NS, hi \in 0..NS : Page(a, b, lo, hi)
  \/ \E b \in Ballots, s \in Slots, v \in Values : Probe(b, s, v)
  \/ \E n \in Acceptors, s \in Slots, v \in Values : Allocate(n, s, v)
  \/ \E a \in Acceptors, b \in Ballots, s \in Slots, v \in Values : Accept(a, b, s, v) \/ Record(a, b, s, v)
  \/ \E a \in Acceptors, s \in Slots, v \in Values : Learn(a, s, v)
  \* `upto = 0` is the widest restart: it may lose any learned record. The
  \* trace names the code's own `upto` (`NodeTrace.tla`).
  \/ \E a \in Acceptors :
       \E lost \in SUBSET {s \in Slots : learned[a][s] # None} : Restart(a, 0, lost)
  \/ \E n \in Acceptors : StepDown(n)
  \/ \E b \in Ballots, s \in Slots, p \in Proxies : Delegate(b, s, p)
  \/ \E p \in Proxies, b \in Ballots, s \in Slots, v \in Values : Fanout(p, b, s, v)
  \/ \E p \in Proxies, s \in Slots, b \in Ballots : Decide(p, s, b)
  \/ \E p \in Proxies : Crash(p)
  \/ Matchmaking /\ \E a \in Acceptors : Shutdown(a)
  \/ Floors /\ \E s \in Slots, high, first \in 0..MaxPos : Fold(s, high, first)
  \/ Floors /\ \E a \in Acceptors, f \in 1..NS : Compact(a, f) \/ Trim(a, f)
  \* A raise of the acceptor floor to the point that the learners hold: a
  \* lower one is a step of the same kind, with fewer slots.
  \/ Floors /\ Points /\ \E a \in Acceptors : RaiseVotes(a, HeldPoint)
  \* A `Nack` of m teaches n the acceptor floor of m.
  \/ Floors /\ Points /\ \E n, m \in Acceptors : TaughtFloor(n, m, afloor[m])
  \/ \E a \in Acceptors, s \in Slots, b \in Ballots : Rot(a, s, b)
  \/ \E a \in Acceptors, s \in Slots : RotLearned(a, s)
  \/ \E a \in Acceptors, s \in -1..(NS - 1) : Hole(a, s)
  \/ \E r \in Replicas, b \in Ballots, s \in Slots, v \in Values : RLearn(r, b, s, v)
  \/ \E r \in Replicas, s \in Slots : RApply(r, s)
  \/ \E r \in Replicas, f \in 1..NS : RCompact(r, f) \/ RTrim(r, f)
  \/ \E r \in Replicas, from \in 0..NS : RBoot(r, from)
  \/ \E a \in Acceptors, c \in Ctxs, fence \in -1..NB : ReadAck(a, c, fence)
  \/ \E n \in Acceptors, b \in Ballots : Basis(n, b)
  \/ \E c \in Ctxs, b \in 0..NB : ReadStart(c, b)
  \/ \E x \in Acceptors \cup Replicas, c \in Ctxs : ReadServe(x, c)
  \/ \E a \in Acceptors, c \in Ctxs : ReadFold(a, c)
  \/ Reads /\ \E s \in Slots : Applied(s)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Safety *)

\* One value for each slot.
Agreement == \A s \in Slots, v, w \in Values : Chosen(s, v) /\ Chosen(s, w) => v = w

\* What a node learned is chosen.
LearnedChosen == \A n \in Acceptors, s \in Slots : learned[n][s] # None => Chosen(s, learned[n][s])

\* A learned slot at or above the acceptor floor holds its record
\* (`mark_chosen`), or a faulty copy of it that a boot read (`Rot`).
LearnRecordsHeld ==
  \A n \in Acceptors, s \in Slots :
    learned[n][s] # None /\ s >= afloor[n] => vote[n][s].val \in {learned[n][s], Lost}

\* One proposal for each slot and ballot.
OneProposal ==
  \A m, n \in msgs : m.type = "2a" /\ n.type = "2a" /\ m.bal = n.bal /\ m.slot = n.slot => m = n

\* Each slot below a floor is chosen, and the acceptor floor is at or above
\* the learned floor.
FloorChosen ==
  \A a \in Acceptors :
    /\ floor[a] <= afloor[a]
    /\ \A s \in Slots : s < afloor[a] => IsChosen(s)

\* Each floor is released by the fold: the records below it are below
\* `first_seq` after some folded slot.
FloorReleased ==
  \A a \in Acceptors :
    floor[a] > 0 =>
      /\ floor[a] <= Len(fold)
      /\ \E t \in Slots : t < Len(fold) /\ \A s \in 0..(floor[a] - 1) : F(s).high <= F(t).first

\* No fill of a chosen slot: a leader never proposes a `Noop` at a slot
\* where a lower ballot chose a command.
NoFillChosen ==
  \A m \in msgs :
    (m.type = "2a" /\ m.val = Noop) =>
      ~\E b \in 1..(m.bal - 1), v \in Commands : ChosenAt(b, m.slot, v)

\* A read of a node or of a replica covers each write that completed before
\* it started, and its reader held (a replica: folded) every slot up to
\* the index it served.
ReadSeesAcked ==
  /\ \A c \in Ctxs : rds[c].state = "done" => rds[c].snap <= rds[c].index
  /\ \A c \in Ctxs : rds[c].state = "done" => rds[c].index <= rds[c].held

\* The history that a matchmaker quorum Q would answer a new ballot.
HistoryOf(Q) == Union({[mm |-> m, hist |-> reg[m], w |-> wm[m]] : m \in Q})

\* No retirement strands a new ballot: whatever matchmaker quorum it hears,
\* each configuration of its history keeps a Phase-1 quorum that did not
\* retire.
Electable ==
  Matchmaking =>
    \A Q \in MQuorums : \A c \in HistoryOf(Q) : \E P \in P1Quorums(c) : P \cap retired = {}

\* A proxy's open round is a round that a leader delegated to it: it fans
\* out only what a delegation names.
RoundDelegated ==
  \A p \in Proxies, s \in Slots, b \in Ballots :
    round[p][s][b] # NoRound =>
      [type |-> "del", bal |-> b, slot |-> s, val |-> round[p][s][b].val, proxy |-> p] \in msgs

\* A proxy commits only a value that is chosen at the round's ballot.
CommitBacked ==
  \A m \in msgs : m.type = "commit" => ChosenAt(m.bal, m.slot, m.val)

\* A learner believes every `Commit` (`on_commit`): two `Commit`s of one
\* slot carry one value.
CommitAgree ==
  \A m, n \in msgs : m.type = "commit" /\ n.type = "commit" /\ m.slot = n.slot => m.val = n.val

\* One node at a time leads at a ballot.
OneHolder == \A n, p \in Acceptors : n # p /\ leads[n] # 0 => leads[n] # leads[p]

\* The frontier of a leader that can exercise its ballot covers its first
\* slot not held (`assert_leader_invariants`).
LeaderFrontier == \A n \in Acceptors : Exercises(n) => FirstUnheld(n) <= nxt[n]

\* Each open round that a leader that can exercise its ballot opened itself
\* (from its Phase-1 frontier when it won) is recorded in its own log (`assert_leader_invariants`),
\* or a boot read the record faulty.
OwnRecorded ==
  \A n \in Acceptors, s \in Slots :
      LET b == leads[n] IN
      (/\ Exercises(n)
       /\ s < nxt[n] /\ ~Holds(n, s)
       /\ s >= front[b]
       /\ Proposed(b, s) # None)
        => vote[n][s] \in {[bal |-> b, val |-> Proposed(b, s)], [bal |-> b, val |-> Lost]}

\* What a replica holds is chosen.
ReplicaChosen ==
  \A r \in Replicas, s \in Slots : rlearned[r][s] # None => Chosen(s, rlearned[r][s])

-----------------------------------------------------------------------------
(* The meaning of the steps: what each rule of the code keeps true. A pass *)
(* check of `checks.txt` names each one that its runs can break.           *)

\* Prepare: a ballot that started is one whose owner promised it, and a
\* ballot whose matchmakers answered selected its configuration.
PromisedPhase == \A b \in Ballots : phase[b] # "idle" => prom[Owner[b]] >= b
AnsweredSelected == \A b \in Ballots : answers[b] # {} \/ matched[b] => cfg[b] # {}

\* With one matchmaker, it answers a ballot once and keeps no registration
\* below its watermark: it registered the ballot of its watermark, and
\* `MatchCheck` refuses a ballot at or below one that it holds. With more
\* matchmakers, one outside the quorum of a GC floor can do both (the code
\* refuses them, `NodeTrace.tla`), so only checks with one matchmaker name
\* these.
OneAnswer == \A b \in Ballots : \A r, q \in answers[b] : r.mm = q.mm => r = q
RegAboveWatermark == \A m \in Matchmakers : \A e \in reg[m] : e[1] >= wm[m]

\* A configuration is bound to its ballot and never edited.
CfgFixed == [][\A b \in Ballots : cfg[b] # {} => cfg'[b] = cfg[b]]_vars

\* With matchmakers, only the configurations of a ballot answer its
\* `Prepare`: the members of `H_b` and of `C_b`, its owner, and the owners
\* of the ballots its matchmaker answers name (asked for their testimony).
PromiseAddressed ==
  Matchmaking =>
    \A m \in msgs :
      m.type = "1b" => m.acc \in UNION hist[m.bal] \cup cfg[m.bal] \cup {Owner[m.bal]} \cup Owners(m.bal)

\* The promise of a node that its ballot names (a member or the owner) is
\* the promise of a ballot that started; without pages or matchmakers, the
\* node answered it (a keep-alive, which answers nothing, is a step of a
\* paged promise only; with matchmakers, a node can take the record of a
\* chosen value at a ballot that has no configuration yet). Each answer
\* covers its records from `from` up to `upto`.
Named(a, b) == a \in cfg[b] \cup {Owner[b]}
PromiseAsked == \A a \in Acceptors : prom[a] > 0 /\ Named(a, prom[a]) => phase[prom[a]] # "idle"
PromiseAnswered ==
  ~Paged /\ ~Matchmaking =>
    \A a \in Acceptors :
      prom[a] > 0 /\ Named(a, prom[a]) =>
        \E m \in msgs : m.type \in {"1b", "2b"} /\ m.acc = a /\ m.bal = prom[a]
PageOrdered ==
  \A m \in msgs :
    m.type = "1b" =>
      /\ m.from <= m.upto
      /\ \A s \in Slots : s < m.from \/ s >= m.upto => m.rep[s] = NoVote

\* A promise never goes down, and a promise asks from at or above the floor
\* (`FloorGuard`: a lower page is refused with a nack).
PromGrows == [][\A a \in Acceptors : prom'[a] >= prom[a]]_vars
PromiseAboveFloor ==
  [][\A m \in msgs' \ msgs : m.type = "1b" => m.from >= afloor[m.acc]]_vars

\* A node that becomes the leader of b holds the promise b: a higher
\* promise closed its campaign (`on_prepare`).
LeadAtPromise ==
  [][\A n \in Acceptors : leads'[n] # 0 /\ leads'[n] # leads[n] => prom'[n] = leads'[n]]_vars

\* The frontier of a leader that can exercise its ballot is above each of
\* its own records (`assert_leader_invariants`).
LeaderCoversOwn ==
  \A n \in Acceptors : Exercises(n) => \A s \in Slots : vote[n][s].bal > 0 => s < nxt[n]

\* No record below the acceptor floor, and no record above the promise.
NoRecordBelowFloor == \A a \in Acceptors, s \in Slots : s < afloor[a] => vote[a][s] = NoVote
PromiseCoversRecords == \A a \in Acceptors, s \in Slots : vote[a][s].bal <= prom[a]

\* A floor never goes down.
FloorGrows == [][\A a \in Acceptors : floor'[a] >= floor[a] /\ afloor'[a] >= afloor[a]]_vars

\* A delegation carries the value that its ballot proposed at its slot.
DelegatedProposed ==
  \A m \in msgs : m.type = "del" => m.val \in Values /\ m.val = Proposed(m.bal, m.slot)

\* A proxy never opens again a round it decided, except after a crash. This
\* restates the guard of `Fanout` (`st = "none"`): it keeps the guard if a
\* later edit of the model loosens it.
NoReopenDecided ==
  [][\A p \in Proxies, s \in Slots, b \in Ballots :
       round[p][s][b].st = "done" /\ crashes' = crashes => round'[p][s][b].st = "done"]_vars

\* The fold: in slot order, of chosen slots; the records of a slot end at
\* or above those of the slots before it, and `first_seq` grows and never
\* passes `next_seq`.
FoldChosen == \A s \in 0..(Len(fold) - 1) : IsChosen(s)
FoldOrdered ==
  \A s \in 0..(Len(fold) - 1) :
    LET before == Max({0} \cup {F(t).high : t \in 0..(s - 1)}) IN
    /\ F(s).high = 0 \/ F(s).high >= before
    /\ s > 0 => F(s).first >= F(s - 1).first
    /\ F(s).first <= Max({before, F(s).high})

\* The read replica holds nothing below its floor, holds each slot its walk
\* folded, and its floor never goes down.
RNoLearnBelowFloor == \A r \in Replicas, s \in Slots : s < rfloor[r] => rlearned[r][s] = None
RFoldedHeld == \A r \in Replicas, s \in Slots : s < rnext[r] => RHolds(r, s)
RFloorGrows == [][\A r \in Replicas : rfloor'[r] >= rfloor[r]]_vars

\* A round that was served was served by a node or a replica.
ReadOwned ==
  \A c \in Ctxs : rds[c].state = "done" => rds[c].at \in Acceptors \cup Replicas

\* A read that was served or that ended stays as it is.
ReadsEnd ==
  [][\A c \in Ctxs :
       rds[c].state \in {"done", "ended"} => rds'[c] = rds[c]]_vars

\* The answers of a round: one for each acceptor, and the fold stops at a
\* Phase-1 quorum.
ReadAnswers ==
  \A c \in Ctxs :
    LET q == rds[c] IN
    /\ \A x, y \in q.answers : x.acc = y.acc => x = y
    /\ q.answers # {} => \E x \in q.answers : ~Whole([q EXCEPT !.answers = @ \ {x}])

\* A read basis is the one of a won leadership.
BasisWon == \A n \in Acceptors : rbasis[n].bal > 0 => rbasis[n].bal \in won

\* The completed writes only grow.
AckedGrows == [][acked' >= acked]_vars

\* The GC request waits for a Phase-2 quorum of `C_b` that holds the prefix
\* below the frontier (`node/gc.rs`).
GcLearned ==
  [][\A b \in Ballots :
       [type |-> "ga", bal |-> b] \in msgs' \ msgs =>
         \E Q \in P2Quorums(cfg[b]) : \A a \in Q, s \in Slots : s < front[b] => Holds(a, s)]_vars

\* A retired node takes no step of the log: its promise, records, learns,
\* floor and leadership stay as they are for good.
RetiredStill ==
  [][\A a \in retired \cap retired' :
       /\ prom'[a] = prom[a] /\ vote'[a] = vote[a] /\ learned'[a] = learned[a]
       /\ floor'[a] = floor[a] /\ afloor'[a] = afloor[a]
       /\ leads'[a] = leads[a] /\ nxt'[a] = nxt[a]
       /\ rotted'[a] = rotted[a]]_vars

\* Reachability controls: each must be violated.
NoChoice == ~\E s \in Slots, v \in Values : Chosen(s, v)
NoCompaction == \A a \in Acceptors : floor[a] = 0
\* A leader holds its own round at a ballot whose configuration leaves it out.
NoOwnRecordOutside == ~\E n \in Acceptors, s \in Slots :
                        /\ vote[n][s].bal > 0
                        /\ n = Owner[vote[n][s].bal]
                        /\ n \notin cfg[vote[n][s].bal]
NoRecordAbove == ~\E n \in Acceptors, s \in Slots :
                   /\ vote[n][s].bal > 0
                   /\ ~ChosenAt(vote[n][s].bal, s, vote[n][s].val)
                   /\ \A m \in msgs : ~(m.type = "2b" /\ m.acc = n /\ m.slot = s /\ m.bal = vote[n][s].bal)
NoServe == \A c \in Ctxs : rds[c].state # "done"
NoRetire == retired = {}
\* A leader moves to its next ballot (`MoveOn`).
NoMove == \A b \in Ballots : phase[b] # "fence"
\* A value chosen at a ballot of a move is learned once its fence is covered.
NoMovedLearn == ~\E n \in Acceptors, s \in Slots, b \in Ballots :
                   /\ learned[n][s] # None
                   /\ ChosenAt(b, s, learned[n][s])
                   /\ [type |-> "1a", bal |-> b, from |-> front[b]] \in msgs
                   /\ b > 1 /\ Owner[b - 1] = Owner[b] /\ b - 1 \in won
                   /\ ~\E c \in Ballots : c < b /\ ChosenAt(c, s, learned[n][s])
NoNoopChosen == ~\E s \in Slots : Chosen(s, Noop)
\* A proxy commits a round.
NoProxyCommit == ~\E m \in msgs : m.type = "commit"
NoFoldHole == \A n \in Acceptors : hole[n] = -1
\* A node raises its acceptor floor to the floor point, above its learned floor.
NoFloorPointRaise == \A n \in Acceptors : afloor[n] = floor[n]

\* Reach: a node takes the floor that a `Nack` of a peer taught, above the
\* point that the learners hold and above its own fold floor (`TaughtFloor`).
NoTaughtFloor ==
  [][\A n, m \in Acceptors :
       ~(/\ afloor[m] > Max({afloor[n], HeldPoint, floor[n]})
         /\ afloor'[n] = afloor[m]
         /\ floor'[n] = floor[n])]_vars
NoBlockedFill == ~\E s \in Slots, n \in Acceptors : Faulty(vote[n][s]) /\ IsChosen(s)
=============================================================================

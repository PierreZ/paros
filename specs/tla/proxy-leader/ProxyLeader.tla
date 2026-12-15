----------------------------- MODULE ProxyLeader -----------------------------
(***************************************************************************)
(* The proxy leader of Compartmentalized Paxos (§3.1) as `paros-consensus` *)
(* builds it (`proxy_leader.rs`), after frankenpaxos (`ProxyLeader.scala`): *)
(* the leader sequences, and a proxy runs the Phase 2 of one round for it. *)
(* #1188 (rework 2.9), #1788 (Compartmentalized C2).                       *)
(*                                                                         *)
(* A proxy decides nothing: it votes on nothing and adopts no ballot. It   *)
(* only fans the `Accept` out, folds the `Accepted`s and announces the     *)
(* `Commit`. A learner believes a `Commit` with no check of its own        *)
(* (`node/learn.rs`, `on_commit`), so the safety of the log rests on one   *)
(* rule of the proxy: it sends `Commit` only on a Phase-2 quorum of the    *)
(* configuration that the round's `Accept` carried, at the round's ballot. *)
(*                                                                         *)
(* A message is never lost from `msgs`, so a message can arrive late, two  *)
(* times, or never.                                                        *)
(*                                                                         *)
(* What the model has, and the code it follows:                            *)
(*   - Leaders, proxies and acceptors are three sets, as in the            *)
(*     compartmentalized deployment.                                       *)
(*   - Each ballot has one owner and one configuration `Cfg[b]`: a         *)
(*     reconfiguration is a round change (`ColocatedNode::reconfigure`).   *)
(*   - Phase 1 of ballot b asks a Phase-1 quorum of the configuration of   *)
(*     every lower ballot (`H_b` of Matchmaker Paxos, with no GC). This    *)
(*     Phase 1 is the seal of the older configurations: an acceptor that   *)
(*     promised b refuses every lower `Accept`.                            *)
(*   - A slot with no reported vote gets any command; a slot with one gets *)
(*     the highest reported vote again.                                    *)
(*   - The leader delegates round (b, s) to the proxy of the pair rule     *)
(*     (`ProxyOf[s, b]`, `AcceptorConfig::proxy_of`). The delegation       *)
(*     carries the configuration of b (`Accept::config`) and the leader's  *)
(*     chosen watermark `known[b]`, the slots it knows committed. It       *)
(*     learns the `Commit`s of its own rounds for sure, and any other      *)
(*     `Commit` maybe (a `Commit` to it can be lost). It proposes no slot  *)
(*     it knows committed.                                                 *)
(*   - A proxy keeps, for each round (s, b), nothing, "pending" or "done"  *)
(*     (frankenpaxos `Pending` and `Done`). A delegation of a round it     *)
(*     holds is ignored. It has no timer and closes nothing on a `Nack`:   *)
(*     an acceptor sends its `Nack` to the leader, so the model leaves it  *)
(*     out.                                                                *)
(*   - What a proxy forgets (paper-silent: frankenpaxos keeps every round  *)
(*     for ever). The leader also beats each proxy with its ballot and its *)
(*     watermark. A delegation or a beat at a higher ballot forgets every  *)
(*     round of the lower ballots, and a delegation or a beat below the    *)
(*     highest ballot is ignored. A watermark above the proxy's own        *)
(*     forgets every round below it and records the ballot it moved at     *)
(*     (`forgot_at`); a delegation below the watermark at that ballot or   *)
(*     below is ignored,                                                   *)
(*     so a proxy never opens a forgotten round again (`NoReopen`, with    *)
(*     the control `Gate = "none"`). The watermark comes only from the     *)
(*     leader of the highest ballot, so a gated delegation is a copy of a  *)
(*     round that its own leader knows committed: the gate costs no round  *)
(*     (`Learned`, with the control `Gate = "stale"`). A round below the   *)
(*     watermark at a later ballot opens: its leader may not know the slot *)
(*     chosen.                                                             *)
(*   - A proxy crash loses every round (nothing durable, `ProxyReady`).    *)
(*   - Liveness comes from the leader: a slot that does not end gets a new *)
(*     round at a higher ballot (`node/recover.rs`), which the pair rule   *)
(*     sends to another proxy. The leader re-sends no `Accept`.            *)
(*                                                                         *)
(* This is the design model of the compartmentalized deployment. The       *)
(* walks of `consensus-sim` are judged by `node/` (`Node.tla`,             *)
(* `ProxyLeaderTrace`).                                                    *)
(*                                                                         *)
(* Constants:                                                              *)
(*   Cfg     the configuration of each ballot.                             *)
(*   Members, Q1, Q2  for each configuration: its acceptors, its Phase-1   *)
(*           quorums, and its Phase-2 quorums for each slot (`column_of`). *)
(*   ProxyOf the proxy of each pair (slot, ballot).                        *)
(*   Count   "quorum": a proxy decides on a Phase-2 quorum of votes.       *)
(*           "short": a control, it decides one vote short of a quorum.    *)
(*   Judge   "carried": a proxy judges a round over the configuration its  *)
(*           delegation carried (the code). "belief": a control, it judges *)
(*           over a belief of its own, the configuration of the first      *)
(*           delegation it took.                                           *)
(*   Gate    "forgot": a delegation below the watermark at the ballot that *)
(*           moved it, or below, is ignored (the code). "none": a control, *)
(*           only a ballot below the highest is ignored. "stale": a        *)
(*           control, a beat below the highest ballot still moves the      *)
(*           watermark, at the highest ballot, so the leader of that       *)
(*           ballot loses its round of a slot it does not know chosen.     *)
(*   Beats   whether the leaders beat the proxies. A check of many ballots *)
(*           or slots leaves the beats out to stay small; the checks with  *)
(*           beats are named in `checks.txt`.                              *)
(*   Crashes how many proxy crashes may happen (in the whole run).         *)
(*   Down    the proxies that never take a step (liveness checks only).    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Acceptors, Leaders, Proxies, Commands, NB, NS, Owner, Cfg,
          Members, Q1, Q2, ProxyOf, Count, Judge, Gate, Beats, Crashes, Down

Ballots == 1..NB
Slots == 0..(NS - 1)
Configs == DOMAIN Members
None == "none"

ASSUME Count \in {"quorum", "short"}
ASSUME Judge \in {"carried", "belief"}
ASSUME Gate \in {"forgot", "none", "stale"}
ASSUME Beats \in BOOLEAN
ASSUME Down \subseteq Proxies
ASSUME Owner \in [Ballots -> Leaders]
ASSUME Cfg \in [Ballots -> Configs]
ASSUME ProxyOf \in [Slots \X Ballots -> Proxies]
ASSUME \A k \in Configs : Members[k] \subseteq Acceptors
ASSUME \A k \in Configs : \A Q \in Q1[k] : Q \subseteq Members[k]
ASSUME \A k \in Configs, s \in Slots : \A Q \in Q2[k][s] : Q \subseteq Members[k]

Vote == [bal : 0..NB, val : Commands \cup {None}]
NoVote == [bal |-> 0, val |-> None]
\* A round at a proxy: nothing, or pending or done with the command and the
\* configuration its delegation carried. A round of nothing reads no `cfg`.
Round == [st : {"none", "pending", "done"}, val : Commands \cup {None}, cfg : Configs]
NoRound == [st |-> "none", val |-> None, cfg |-> CHOOSE k \in Configs : TRUE]

VARIABLES prom,     \* acceptor: its promise
          vote,     \* acceptor: its vote, per slot
          phase,    \* ballot: "idle", "p1" or "p2"
          safe,     \* ballot: per slot, the value its Phase 1 must propose
          prop,     \* ballot: per slot, the value it proposed
          known,    \* ballot: its leader's chosen watermark
          pbal,     \* proxy: the highest ballot a delegation or a beat carried
          pwm,      \* proxy: its watermark
          pforgot,  \* proxy: its highest ballot when its watermark last moved
          pfirst,   \* proxy: {the configuration of its first delegation}, or {} (`Judge = "belief"`)
          round,    \* proxy: per slot and ballot, its round
          crashes,  \* how many proxy crashes happened
          msgs      \* every message sent

proxyVars == <<pbal, pwm, pforgot, pfirst, round, crashes>>
vars == <<prom, vote, phase, safe, prop, known, proxyVars, msgs>>

Msg ==
  [type : {"1a"}, bal : Ballots]
    \cup [type : {"1b"}, acc : Acceptors, bal : Ballots, rep : [Slots -> Vote]]
    \cup [type : {"del"}, bal : Ballots, slot : Slots, val : Commands, cfg : Configs,
          wm : 0..NS, proxy : Proxies]
    \cup [type : {"2a"}, bal : Ballots, slot : Slots, val : Commands]
    \cup [type : {"2b"}, acc : Acceptors, bal : Ballots, slot : Slots, val : Commands]
    \cup [type : {"commit"}, bal : Ballots, slot : Slots, val : Commands]
    \cup [type : {"beat"}, bal : Ballots, wm : 0..NS]

TypeOK ==
  /\ prom \in [Acceptors -> 0..NB]
  /\ vote \in [Acceptors -> [Slots -> Vote]]
  /\ phase \in [Ballots -> {"idle", "p1", "p2"}]
  /\ safe \in [Ballots -> [Slots -> Commands \cup {None}]]
  /\ prop \in [Ballots -> [Slots -> Commands \cup {None}]]
  /\ known \in [Ballots -> 0..NS]
  /\ pbal \in [Proxies -> 0..NB]
  /\ pwm \in [Proxies -> 0..NS]
  /\ pforgot \in [Proxies -> 0..NB]
  /\ pfirst \in [Proxies -> SUBSET Configs]
  /\ round \in [Proxies -> [Slots -> [Ballots -> Round]]]
  /\ crashes \in Nat
  /\ msgs \subseteq Msg

EmptyRounds == [s \in Slots |-> [b \in Ballots |-> NoRound]]

Init ==
  /\ prom = [a \in Acceptors |-> 0]
  /\ vote = [a \in Acceptors |-> [s \in Slots |-> NoVote]]
  /\ phase = [b \in Ballots |-> "idle"]
  /\ safe = [b \in Ballots |-> [s \in Slots |-> None]]
  /\ prop = [b \in Ballots |-> [s \in Slots |-> None]]
  /\ known = [b \in Ballots |-> 0]
  /\ pbal = [p \in Proxies |-> 0]
  /\ pwm = [p \in Proxies |-> 0]
  /\ pforgot = [p \in Proxies |-> 0]
  /\ pfirst = [p \in Proxies |-> {}]
  /\ round = [p \in Proxies |-> EmptyRounds]
  /\ crashes = 0
  /\ msgs = {}

Send(m) == msgs' = msgs \cup {m}

\* A proxy sent a `Commit` for slot s. A learner believes it with no check
\* of its own (`on_commit`), so the model reads what a node learns from the
\* `Commit`s.
Committed(s) == \E m \in msgs : m.type = "commit" /\ m.slot = s

\* The committed prefix: every slot below it is committed.
Watermark == CHOOSE w \in 0..NS : /\ \A s \in 0..(w - 1) : Committed(s)
                                  /\ w < NS => ~Committed(w)

\* The prefix that the rounds of ballot b committed.
OwnWm(b) ==
  CHOOSE w \in 0..NS :
    /\ \A s \in 0..(w - 1) : \E m \in msgs : m.type = "commit" /\ m.bal = b /\ m.slot = s
    /\ w < NS => ~\E m \in msgs : m.type = "commit" /\ m.bal = b /\ m.slot = w

\* The configurations whose Phase-1 quorums ballot b needs: those of every
\* lower ballot.
History(b) == {Cfg[c] : c \in 1..(b - 1)}

\* The acceptors that the `Accept` of a round at slot s goes to over
\* configuration k: the slot's column on a grid, every member on a majority.
Addressees(k, s) == UNION Q2[k][s]

-----------------------------------------------------------------------------
(* Phase 1, run by the leader *)

Prepare(b) ==
  /\ phase[b] = "idle"
  /\ phase' = [phase EXCEPT ![b] = "p1"]
  /\ Send([type |-> "1a", bal |-> b])
  /\ UNCHANGED <<prom, vote, safe, prop, known, proxyVars>>

\* Acceptor a of a configuration of the history promises ballot b and
\* reports its votes.
Promise(a, b) ==
  /\ [type |-> "1a", bal |-> b] \in msgs
  /\ a \in UNION {Members[k] : k \in History(b)}
  /\ prom[a] < b
  /\ prom' = [prom EXCEPT ![a] = b]
  /\ Send([type |-> "1b", acc |-> a, bal |-> b, rep |-> vote[a]])
  /\ UNCHANGED <<vote, phase, safe, prop, known, proxyVars>>

\* The highest vote that the promises S report at slot s.
Top(S, s) ==
  LET rep == {m \in S : m.rep[s].bal > 0}
  IN IF rep = {} THEN NoVote
     ELSE (CHOOSE m \in rep : \A n \in rep : n.rep[s].bal <= m.rep[s].bal).rep[s]

\* The leader of ballot b wins on the promises S, one for each acceptor,
\* with a Phase-1 quorum of every configuration of its history.
Win(b) ==
  /\ phase[b] = "p1"
  /\ \E S \in SUBSET {m \in msgs : m.type = "1b" /\ m.bal = b} :
       /\ \A k \in History(b) : \E Q \in Q1[k] : Q \subseteq {m.acc : m \in S}
       /\ safe' = [safe EXCEPT ![b] = [s \in Slots |-> Top(S, s).val]]
  /\ phase' = [phase EXCEPT ![b] = "p2"]
  /\ UNCHANGED <<prom, vote, prop, known, proxyVars, msgs>>

-----------------------------------------------------------------------------
(* Phase 2: the leader sequences, a proxy fans out and folds *)

\* The leader of ballot b picks the value of slot s, and delegates the
\* round to the proxy of the pair rule. The delegation carries the
\* configuration of b and the leader's watermark. A re-send of the same
\* delegation is the same message: the leader re-sends no `Accept`. The
\* leader proposes no slot it knows committed: the code runs a round below
\* its own watermark colocated (`proxy_for`), so no delegation goes below it.
Propose(b, s, v) ==
  /\ phase[b] = "p2"
  /\ prop[b][s] = None
  /\ s >= known[b]
  /\ IF safe[b][s] # None THEN v = safe[b][s] ELSE v \in Commands
  /\ prop' = [prop EXCEPT ![b][s] = v]
  /\ Send([type |-> "del", bal |-> b, slot |-> s, val |-> v, cfg |-> Cfg[b],
           wm |-> known[b], proxy |-> ProxyOf[s, b]])
  /\ UNCHANGED <<prom, vote, phase, safe, known, proxyVars>>

\* The rounds that proxy p still holds once it heard ballot hi and the
\* watermark w: no round of a ballot below hi, and, when w moves its
\* watermark, no round below w.
Kept(p, hi, w) ==
  [s \in Slots |-> [b \in Ballots |->
     IF b < hi \/ (w > pwm[p] /\ s < w) THEN NoRound ELSE round[p][s][b]]]

\* The rounds that Kept(p, hi, w) drops, pending or done.
Dropped(p, hi, w) ==
  {x \in Slots \X Ballots : round[p][x[1]][x[2]].st # "none"
                            /\ Kept(p, hi, w)[x[1]][x[2]].st = "none"}

\* Proxy p's watermark and `forgot_at` once it heard ballot hi and w.
NewWm(p, w) == IF w > pwm[p] THEN w ELSE pwm[p]
NewForgot(p, hi, w) == IF w > pwm[p] THEN hi ELSE pforgot[p]

\* Proxy p reads delegation m (`on_delegated`). A delegation below its
\* highest ballot is ignored (no step). Else it forgets the rounds of the
\* lower ballots and below the delegation's watermark, then opens the round
\* and fans the `Accept` out, unless it holds the round (pending or done)
\* or, with `Gate = "forgot"`, the slot is below the watermark at a ballot
\* no later than the one that moved it.
Delegated(p, m) ==
  /\ p \notin Down
  /\ m.type = "del" /\ m.proxy = p
  /\ m.bal >= pbal[p]
  /\ LET kept == Kept(p, m.bal, m.wm)
         wm == NewWm(p, m.wm)
         fa == NewForgot(p, m.bal, m.wm)
         gated == Gate # "none" /\ m.slot < wm /\ m.bal <= fa
         opens == ~gated /\ kept[m.slot][m.bal].st = "none"
     IN /\ pbal' = [pbal EXCEPT ![p] = m.bal]
        /\ pwm' = [pwm EXCEPT ![p] = wm]
        /\ pforgot' = [pforgot EXCEPT ![p] = fa]
        /\ pfirst' = [pfirst EXCEPT ![p] = IF Judge = "belief" /\ @ = {} THEN {m.cfg} ELSE @]
        /\ round' = [round EXCEPT ![p] =
                       IF opens
                       THEN [kept EXCEPT ![m.slot][m.bal] =
                               [st |-> "pending", val |-> m.val, cfg |-> m.cfg]]
                       ELSE kept]
        /\ IF opens THEN Send([type |-> "2a", bal |-> m.bal, slot |-> m.slot, val |-> m.val])
                     ELSE UNCHANGED msgs
  /\ UNCHANGED <<prom, vote, phase, safe, prop, known, crashes>>

\* The leader of ballot b beats: its ballot and its watermark go to every
\* proxy (`broadcast_heartbeat`).
Beat(b) ==
  /\ Beats
  /\ phase[b] = "p2"
  /\ Send([type |-> "beat", bal |-> b, wm |-> known[b]])
  /\ UNCHANGED <<prom, vote, phase, safe, prop, known, proxyVars>>

\* Proxy p reads beat m: a higher ballot forgets the rounds of the lower
\* ones, and a watermark above its own forgets the rounds below it. A beat
\* opens nothing. A beat below its highest ballot is ignored (no step),
\* except with the control `Gate = "stale"`.
Heard(p, m) ==
  /\ p \notin Down
  /\ m.type = "beat"
  /\ m.bal >= pbal[p] \/ Gate = "stale"
  /\ LET hi == IF m.bal > pbal[p] THEN m.bal ELSE pbal[p]
     IN /\ pbal' = [pbal EXCEPT ![p] = hi]
        /\ pwm' = [pwm EXCEPT ![p] = NewWm(p, m.wm)]
        /\ pforgot' = [pforgot EXCEPT ![p] = NewForgot(p, hi, m.wm)]
        /\ round' = [round EXCEPT ![p] = Kept(p, hi, m.wm)]
  /\ UNCHANGED <<prom, vote, phase, safe, prop, known, pfirst, crashes, msgs>>

\* The leader of ballot b learns the `Commit`s of its own rounds.
LearnOwn(b) ==
  /\ phase[b] = "p2"
  /\ OwnWm(b) > known[b]
  /\ known' = [known EXCEPT ![b] = OwnWm(b)]
  /\ UNCHANGED <<prom, vote, phase, safe, prop, proxyVars, msgs>>

\* The leader of ballot b learns every `Commit` sent so far. This step may
\* never happen: a `Commit` of another ballot's round can be lost on its way.
Learn(b) ==
  /\ phase[b] = "p2"
  /\ Watermark > known[b]
  /\ known' = [known EXCEPT ![b] = Watermark]
  /\ UNCHANGED <<prom, vote, phase, safe, prop, proxyVars, msgs>>

\* Acceptor a votes for the value of ballot b at slot s.
Accept(a, b, s) ==
  /\ a \in Addressees(Cfg[b], s)
  /\ prom[a] <= b
  /\ \E m \in msgs :
       /\ m.type = "2a" /\ m.bal = b /\ m.slot = s
       /\ prom' = [prom EXCEPT ![a] = b]
       /\ vote' = [vote EXCEPT ![a][s] = [bal |-> b, val |-> m.val]]
       /\ Send([type |-> "2b", acc |-> a, bal |-> b, slot |-> s, val |-> m.val])
  /\ UNCHANGED <<phase, safe, prop, known, proxyVars>>

Voted(a, b, s, v) == [type |-> "2b", acc |-> a, bal |-> b, slot |-> s, val |-> v] \in msgs

\* A value is chosen at slot s once a Phase-2 quorum of the configuration
\* of ballot b voted for it at b.
ChosenAt(b, s, v) == \E Q \in Q2[Cfg[b]][s] : \A a \in Q : Voted(a, b, s, v)

\* The votes that a proxy counts as a decision of value v at ballot b and
\* slot s over configuration k.
Counted(k, b, s, v) ==
  \E Q \in Q2[k][s] :
    IF Count = "quorum" THEN \A a \in Q : Voted(a, b, s, v)
    ELSE \E x \in Q : \A a \in Q \ {x} : Voted(a, b, s, v)

\* Proxy p decides its pending round (s, b): it sends `Commit` to the
\* learners and marks the round done. It judges the round over the
\* configuration its delegation carried, or, with `Judge = "belief"`, over
\* the configuration of the first delegation it took.
Decide(p, s, b) ==
  LET r == round[p][s][b]
      k == IF Judge = "carried" THEN r.cfg ELSE CHOOSE c \in pfirst[p] : TRUE
  IN /\ r.st = "pending"
     /\ Counted(k, b, s, r.val)
     /\ round' = [round EXCEPT ![p][s][b] = [r EXCEPT !.st = "done"]]
     /\ Send([type |-> "commit", bal |-> b, slot |-> s, val |-> r.val])
     /\ UNCHANGED <<prom, vote, phase, safe, prop, known, pbal, pwm, pforgot, pfirst, crashes>>

\* Proxy p crashes and boots empty.
Crash(p) ==
  /\ crashes < Crashes
  /\ crashes' = crashes + 1
  /\ pbal' = [pbal EXCEPT ![p] = 0]
  /\ pwm' = [pwm EXCEPT ![p] = 0]
  /\ pforgot' = [pforgot EXCEPT ![p] = 0]
  /\ pfirst' = [pfirst EXCEPT ![p] = {}]
  /\ round' = [round EXCEPT ![p] = EmptyRounds]
  /\ UNCHANGED <<prom, vote, phase, safe, prop, known, msgs>>

Next ==
  \/ \E b \in Ballots : Prepare(b) \/ Win(b)
  \/ \E a \in Acceptors, b \in Ballots : Promise(a, b)
  \/ \E b \in Ballots, s \in Slots, v \in Commands : Propose(b, s, v)
  \/ \E b \in Ballots : Beat(b) \/ LearnOwn(b) \/ Learn(b)
  \/ \E p \in Proxies, m \in msgs : Delegated(p, m) \/ Heard(p, m)
  \/ \E a \in Acceptors, b \in Ballots, s \in Slots : Accept(a, b, s)
  \/ \E p \in Proxies, s \in Slots, b \in Ballots : Decide(p, s, b)
  \/ \E p \in Proxies : Crash(p)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Liveness *)

\* The last ballot NB is the leader that no higher ballot preempts: the new
\* round of a slot that did not end. Its owner, each acceptor and each
\* proxy that is not down keep taking their steps. A proxy in Down is gone
\* for good; the leader does not know it.
Fairness ==
  /\ WF_vars(Prepare(NB))
  /\ WF_vars(Win(NB))
  /\ \A s \in Slots : WF_vars(\E v \in Commands : Propose(NB, s, v))
  /\ \A a \in Acceptors :
       /\ WF_vars(Promise(a, NB))
       /\ \A s \in Slots : WF_vars(Accept(a, NB, s))
  /\ \A p \in Proxies \ Down :
       /\ WF_vars(\E m \in msgs : m.bal = NB /\ Delegated(p, m))
       /\ \A s \in Slots : WF_vars(Decide(p, s, NB))
  /\ WF_vars(LearnOwn(NB))

LiveSpec == Spec /\ Fairness

\* Every slot gets a `Commit`: the round of the last ballot goes to the
\* proxy of its pair, which runs.
Ends == <>(\A s \in Slots : Committed(s))

\* The leader of the last ballot learns every slot committed, with no
\* `Commit` of another ballot: a proxy never drops its round for a
\* watermark that its leader did not teach.
Learned == <>(known[NB] = NS)

-----------------------------------------------------------------------------
(* Safety *)

Chosen(s, v) == \E b \in Ballots : ChosenAt(b, s, v)

\* One command for each slot.
Agreement == \A s \in Slots, v, w \in Commands : Chosen(s, v) /\ Chosen(s, w) => v = w

\* An acceptor promises only a ballot that started.
PromiseStarted ==
  [][\A a \in DOMAIN prom : prom'[a] # prom[a] => phase[prom'[a]] # "idle"]_vars

\* A promise never goes down.
PromGrows == [][\A a \in Acceptors : prom'[a] >= prom[a]]_vars

\* The leader of a ballot computes its safe values once, at its win.
SafeFixed == [][\A b \in Ballots : phase[b] = "p2" => safe'[b] = safe[b]]_vars

\* A proxy of Down never takes a step.
DownStill == [][\A p \in Down : round'[p] = round[p]]_vars

\* A round at a proxy carries the configuration of its ballot: the proxy
\* takes it from the delegation alone.
RoundCfg == \A p \in Proxies, s \in Slots, b \in Ballots :
              round[p][s][b].st # "none" => round[p][s][b].cfg = Cfg[b]

\* The rule of the proxy: each `Commit` is backed by a Phase-2 quorum of
\* the configuration that its round's `Accept` carried, at its ballot.
CommitBacked == \A m \in msgs : m.type = "commit" => ChosenAt(m.bal, m.slot, m.val)

\* A learner believes every `Commit` (`on_commit`), so two `Commit`s of
\* two values at one slot make two nodes learn two values.
CommitAgree == \A m, n \in msgs :
                 m.type = "commit" /\ n.type = "commit" /\ m.slot = n.slot => m.val = n.val

\* Reachability controls: each must be violated.
\* A proxy commits a round.
NoCommit == ~\E m \in msgs : m.type = "commit"
\* A proxy commits a round of a ballot whose configuration a higher ballot
\* sealed: its Phase 1 is won.
NoSealedCommit == ~\E m \in msgs : m.type = "commit" /\ \E c \in Ballots : c > m.bal /\ phase[c] = "p2"
\* Two proxies decide the same slot, at two ballots.
NoBothCommit == ~\E s \in Slots, p, q \in Proxies, b, c \in Ballots :
                  p # q /\ round[p][s][b].st = "done" /\ round[q][s][c].st = "done"
\* A proxy forgets a round (below a watermark, or of a lower ballot).
NoForget == [][\A p \in Proxies, s \in Slots, b \in Ballots :
                 round[p][s][b].st # "none" /\ round'[p][s][b].st = "none" => crashes' # crashes]_vars

\* A proxy holds the rounds of its highest ballot only.
OneBallot == \A p \in Proxies, s \in Slots, b \in Ballots :
               round[p][s][b].st # "none" => b = pbal[p]

\* A proxy holds no round that it may have forgotten: none of a ballot
\* below its highest, and none below its watermark at the ballot that
\* moved it or below. So it never opens a forgotten round again, until it
\* crashes.
NoReopen == \A p \in Proxies, s \in Slots, b \in Ballots :
              round[p][s][b].st # "none" => ~(s < pwm[p] /\ b <= pforgot[p])

\* Reachability control: a proxy forgets the rounds of a lower ballot on a
\* beat of a higher one.
NoBeatForget == [][\A p \in Proxies, m \in msgs :
                     Heard(p, m) /\ m.bal > pbal[p] => Dropped(p, m.bal, m.wm) = {}]_vars
=============================================================================

// -*- mode: Bluespec; -*-
/// Single-decree Matchmaker Paxos (Whittaker et al., "Matchmaker Paxos: A
/// Reconfigurable Consensus Protocol", section 3), with the garbage
/// collection of its sections 3.4 and 3.5 and the retirement of an acceptor.
///
/// Each ballot has one proposer, and the proposer selects one configuration
/// for its ballot. A reconfiguration is a ballot whose configuration is new.
/// A ballot runs three phases:
///
/// 1. Matchmaking. The proposer registers `(b, C_b)` at the matchmakers. A
///    matchmaker refuses `b` if it holds a registration at `b` or above, or
///    if `b` is below its GC watermark. Else it records `(b, C_b)` and
///    answers with its registrations below `b` and its watermark. The
///    proposer closes on the answers of a matchmaker quorum: the history
///    `H_b` is the union of the answers, above the maximum watermark.
/// 2. Phase 1 needs a promise quorum of every configuration in `H_b`.
/// 3. Phase 2 addresses `C_b` alone.
///
/// GC. The proposer of `b` asks the matchmakers to forget the ballots below
/// `b` when its value is chosen at `b` (scenario 1) or when its Phase 1
/// found no vote (scenario 2). A matchmaker raises its watermark to `b`,
/// deletes its registrations below `b` and acks. The floor `b` is effective
/// once a matchmaker quorum acked it. Only then may an acceptor that no
/// registration at `b` or above names retire.
///
/// Each constant selects a rule. The first value of each is the rule of the
/// paper. Each other value is a control: a check with it must fail.
module Matchmaker {
  /// The acceptor pool.
  const ACCEPTORS: Set[str]
  /// The configurations that a ballot can select.
  const CONFIGS: Set[Set[str]]
  const MATCHMAKERS: Set[str]
  const VALUES: Set[str]
  /// The ballots are `1` to `NB`.
  const NB: int
  /// "every": a Phase-1 quorum of each configuration in `H_b`.
  /// "union": a majority of the union of `H_b`. "own": a majority of `C_b`.
  const PHASE1: str
  /// true: a matchmaker refuses `b` when it holds a registration at `b` or
  /// above. false: it registers `b` anyway.
  const MATCH_CHECK: bool
  /// "quorum": the proposer closes on a matchmaker quorum. "one": on one answer.
  const HISTORIES: str
  /// "round": Phase 2 addresses `C_b`. "edit": the proposer may send its
  /// Phase 2 to another configuration, with no new ballot.
  const RECONFIG: str
  /// "paper": scenarios 1 and 2. "early": the proposer asks for GC as soon
  /// as its Phase 1 is done. "off": no GC.
  const GC: str
  /// "max": a history keeps the entries at or above the maximum watermark of
  /// the answers. "min": at or above the minimum.
  const WATERMARK: str
  /// true: a matchmaker refuses a configuration that names a retired acceptor.
  const TOMB: bool
  /// "effective": an acceptor retires above an effective floor. "oneAck":
  /// the floor counts as effective at one ack. "removed": an acceptor
  /// retires when the newest configuration does not name it. "off".
  const RETIRE: str

  type Config = Set[str]
  type Entry = (int, Config)
  type Answer = { mm: str, hist: Set[Entry], w: int }
  type Promise = { acc: str, bal: int, vbal: int, vval: str }
  type Proposal = { bal: int, value: str, cfg: Config }
  type Vote = { acc: str, bal: int, value: str }

  pure val BALLOTS = 1.to(NB)
  pure val NONE = "none"
  pure val NO_CONFIG: Config = Set()

  pure def majority(q: Set[str], s: Set[str]): bool = 2 * q.intersect(s).size() > s.size()
  pure def max(s: Set[int]): int = s.fold(0, (m, x) => if (x > m) x else m)
  pure def min(s: Set[int]): int = s.fold(NB + 1, (m, x) => if (x < m) x else m)

  /// ballot: its configuration, the empty set before matchmaking
  var cfg: int -> Config
  /// matchmaker: its registrations
  var reg: str -> Set[Entry]
  /// matchmaker: its GC watermark
  var wm: str -> int
  /// ballot: the matchmaking answers
  var answers: int -> Set[Answer]
  /// ballot: true once its matchmaking phase closed
  var matched: int -> bool
  /// ballot: `H_b`, the configurations of its Phase 1
  var hist: int -> Set[Config]
  /// ballot: "wait", "empty" (Phase 1 found no vote) or "found"
  var p1: int -> str
  /// acceptor: the highest ballot it promised or voted at
  var prom: str -> int
  /// acceptor: the ballot of its vote, 0 when it has none
  var vbal: str -> int
  /// acceptor: the value of its vote
  var vval: str -> str
  /// the acceptors that shut down
  var retired: Set[str]
  /// every message sent
  var msgs1a: Set[int]
  var msgs1b: Set[Promise]
  var msgs2a: Set[Proposal]
  var msgs2b: Set[Vote]
  var gcAsks: Set[int]
  var gcAcks: Set[(str, int)]

  action init = all {
    cfg' = BALLOTS.mapBy(_ => NO_CONFIG),
    reg' = MATCHMAKERS.mapBy(_ => Set()),
    wm' = MATCHMAKERS.mapBy(_ => 0),
    answers' = BALLOTS.mapBy(_ => Set()),
    matched' = BALLOTS.mapBy(_ => false),
    hist' = BALLOTS.mapBy(_ => Set()),
    p1' = BALLOTS.mapBy(_ => "wait"),
    prom' = ACCEPTORS.mapBy(_ => 0),
    vbal' = ACCEPTORS.mapBy(_ => 0),
    vval' = ACCEPTORS.mapBy(_ => NONE),
    retired' = Set(),
    msgs1a' = Set(),
    msgs1b' = Set(),
    msgs2a' = Set(),
    msgs2b' = Set(),
    gcAsks' = Set(),
    gcAcks' = Set(),
  }

  action keepMatchmakers = all { reg' = reg, wm' = wm, answers' = answers }
  action keepProposers = all { cfg' = cfg, matched' = matched, hist' = hist, p1' = p1 }
  action keepAcceptors = all { prom' = prom, vbal' = vbal, vval' = vval, retired' = retired }
  action keepPaxosMsgs = all { msgs1a' = msgs1a, msgs1b' = msgs1b, msgs2a' = msgs2a, msgs2b' = msgs2b }
  action keepGcMsgs = all { gcAsks' = gcAsks, gcAcks' = gcAcks }

  /// The history that the answers `s` give: their union above the maximum
  /// watermark (the minimum with the control `WATERMARK = "min"`).
  def history(s: Set[Answer]): Set[Config] = {
    val ws = s.map(r => r.w)
    val w = if (s == Set()) 0 else if (WATERMARK == "max") max(ws) else min(ws)
    s.map(r => r.hist).flatten().filter(e => e._1 >= w).map(e => e._2)
  }

  /// A value is chosen at ballot `b` once a majority of the configuration of
  /// its Phase 2 voted for it.
  def chosenAt(b: int, v: str): bool =
    msgs2a.exists(m => and {
      m.bal == b,
      m.value == v,
      majority(m.cfg.filter(a => msgs2b.contains({ acc: a, bal: b, value: v })), m.cfg),
    })
  def chosen(v: str): bool = BALLOTS.exists(b => chosenAt(b, v))

  // Matchmaking

  /// The proposer of ballot `b` selects its configuration and sends MatchA.
  action choose(b: int, c: Config): bool = all {
    cfg.get(b) == NO_CONFIG,
    cfg' = cfg.set(b, c),
    matched' = matched, hist' = hist, p1' = p1,
    keepMatchmakers, keepAcceptors, keepPaxosMsgs, keepGcMsgs,
  }

  /// Matchmaker `m` registers ballot `b` and answers with its registrations
  /// below `b`.
  action register(m: str, b: int): bool = all {
    cfg.get(b) != NO_CONFIG,
    b >= wm.get(m),
    MATCH_CHECK implies not(reg.get(m).exists(e => e._1 >= b)),
    TOMB implies cfg.get(b).intersect(retired) == Set(),
    reg' = reg.setBy(m, r => r.union(Set((b, cfg.get(b))))),
    answers' = answers.setBy(b, s => s.union(Set({
      mm: m, hist: reg.get(m).filter(e => e._1 < b), w: wm.get(m),
    }))),
    wm' = wm,
    keepProposers, keepAcceptors, keepPaxosMsgs, keepGcMsgs,
  }

  /// The proposer of ballot `b` closes its matchmaking phase on the answers
  /// `s` and opens Phase 1.
  action closeMatch(b: int, s: Set[Answer]): bool = all {
    not(matched.get(b)),
    if (HISTORIES == "quorum") majority(s.map(r => r.mm), MATCHMAKERS) else s.size() == 1,
    hist' = hist.set(b, history(s)),
    matched' = matched.set(b, true),
    msgs1a' = msgs1a.union(Set(b)),
    cfg' = cfg, p1' = p1,
    msgs1b' = msgs1b, msgs2a' = msgs2a, msgs2b' = msgs2b,
    keepMatchmakers, keepAcceptors, keepGcMsgs,
  }

  // Phase 1 and Phase 2

  /// The configurations whose acceptors Phase 1 of ballot `b` asks.
  def asked(b: int): Set[Config] = if (PHASE1 == "own") Set(cfg.get(b)) else hist.get(b)

  /// Acceptor `a` promises ballot `b` and reports its vote. A removed
  /// acceptor answers until it retires.
  action promise(a: str, b: int): bool = all {
    not(retired.contains(a)),
    asked(b).flatten().contains(a),
    prom.get(a) < b,
    prom' = prom.set(a, b),
    msgs1b' = msgs1b.union(Set({ acc: a, bal: b, vbal: vbal.get(a), vval: vval.get(a) })),
    vbal' = vbal, vval' = vval, retired' = retired,
    msgs1a' = msgs1a, msgs2a' = msgs2a, msgs2b' = msgs2b,
    keepMatchmakers, keepProposers, keepGcMsgs,
  }

  /// The promises of the acceptors `acc` close Phase 1 of ballot `b`.
  def phase1Done(b: int, acc: Set[str]): bool =
    if (PHASE1 == "every") hist.get(b).forall(c => majority(acc, c))
    else if (PHASE1 == "union") hist.get(b) == Set() or majority(acc, hist.get(b).flatten())
    else majority(acc, cfg.get(b))

  /// The values that a proposer may select from the promises `s`.
  def selectable(s: Set[Promise]): Set[str] = {
    val rep = s.filter(m => m.vbal > 0)
    if (rep == Set()) VALUES
    else rep.filter(m => rep.forall(n => n.vbal <= m.vbal)).map(m => m.vval)
  }

  /// The proposer of ballot `b` closes Phase 1 on the promises `s` and
  /// opens Phase 2 with the value `v` in the configuration `c`.
  action propose(b: int, s: Set[Promise], v: str, c: Config): bool = all {
    matched.get(b),
    p1.get(b) == "wait",
    phase1Done(b, s.map(m => m.acc)),
    selectable(s).contains(v),
    if (RECONFIG == "edit") true else c == cfg.get(b),
    p1' = p1.set(b, if (s.exists(m => m.vbal > 0)) "found" else "empty"),
    msgs2a' = msgs2a.union(Set({ bal: b, value: v, cfg: c })),
    cfg' = cfg, matched' = matched, hist' = hist,
    msgs1a' = msgs1a, msgs1b' = msgs1b, msgs2b' = msgs2b,
    keepMatchmakers, keepAcceptors, keepGcMsgs,
  }

  /// Acceptor `a` votes for the proposal `m`.
  action accept(a: str, m: Proposal): bool = all {
    not(retired.contains(a)),
    prom.get(a) <= m.bal,
    m.cfg.contains(a),
    prom' = prom.set(a, m.bal),
    vbal' = vbal.set(a, m.bal),
    vval' = vval.set(a, m.value),
    msgs2b' = msgs2b.union(Set({ acc: a, bal: m.bal, value: m.value })),
    retired' = retired,
    msgs1a' = msgs1a, msgs1b' = msgs1b, msgs2a' = msgs2a,
    keepMatchmakers, keepProposers, keepGcMsgs,
  }

  // Garbage collection and retirement

  /// The proposer of ballot `b` asks the matchmakers to forget the ballots
  /// below `b`.
  action gcAsk(b: int): bool = all {
    if (GC == "paper") p1.get(b) == "empty" or VALUES.exists(v => chosenAt(b, v))
    else if (GC == "early") p1.get(b) != "wait"
    else false,
    not(gcAsks.contains(b)),
    gcAsks' = gcAsks.union(Set(b)),
    gcAcks' = gcAcks,
    keepMatchmakers, keepProposers, keepAcceptors, keepPaxosMsgs,
  }

  /// Matchmaker `m` raises its watermark to `b`, forgets what is below, and acks.
  action gcAck(m: str, b: int): bool = all {
    gcAsks.contains(b),
    not(gcAcks.contains((m, b))),
    val w = if (b > wm.get(m)) b else wm.get(m)
    all {
      wm' = wm.set(m, w),
      reg' = reg.setBy(m, r => r.filter(e => e._1 >= w)),
    },
    gcAcks' = gcAcks.union(Set((m, b))),
    gcAsks' = gcAsks,
    answers' = answers,
    keepProposers, keepAcceptors, keepPaxosMsgs,
  }

  /// The floors that count as effective.
  def effective(f: int): bool = {
    val acked = MATCHMAKERS.filter(m => gcAcks.contains((m, f)))
    if (RETIRE == "oneAck") acked != Set() else majority(acked, MATCHMAKERS)
  }

  /// No registration at `f` or above names the acceptor `a`.
  def unnamed(a: str, f: int): bool =
    MATCHMAKERS.forall(m => reg.get(m).forall(e => e._1 >= f implies not(e._2.contains(a))))

  /// The newest configuration that a matchmaking phase gave.
  def newest: Config = cfg.get(max(BALLOTS.filter(b => matched.get(b))))

  /// Acceptor `a` shuts down.
  action shutdown(a: str): bool = all {
    not(retired.contains(a)),
    if (RETIRE == "effective" or RETIRE == "oneAck") BALLOTS.exists(f => effective(f) and unnamed(a, f))
    else if (RETIRE == "removed") BALLOTS.exists(b => matched.get(b)) and not(newest.contains(a))
    else false,
    retired' = retired.union(Set(a)),
    prom' = prom, vbal' = vbal, vval' = vval,
    keepMatchmakers, keepProposers, keepPaxosMsgs, keepGcMsgs,
  }

  // One action for each step, with the choices of that step alone.

  action stepChoose = {
    nondet b = BALLOTS.oneOf()
    nondet c = CONFIGS.oneOf()
    choose(b, c)
  }
  action stepRegister = {
    nondet m = MATCHMAKERS.oneOf()
    nondet b = BALLOTS.oneOf()
    register(m, b)
  }
  action stepCloseMatch = {
    nondet b = BALLOTS.oneOf()
    nondet s = answers.get(b).powerset().oneOf()
    closeMatch(b, s)
  }
  action stepPromise = {
    nondet a = ACCEPTORS.oneOf()
    nondet b = BALLOTS.oneOf()
    promise(a, b)
  }
  action stepPropose = {
    nondet b = BALLOTS.oneOf()
    nondet s = msgs1b.filter(p => p.bal == b).powerset().oneOf()
    nondet v = VALUES.oneOf()
    nondet c = CONFIGS.oneOf()
    propose(b, s, v, c)
  }
  action stepAccept = all {
    msgs2a != Set(),
    nondet a = ACCEPTORS.oneOf()
    nondet m = msgs2a.oneOf()
    accept(a, m),
  }
  action stepGcAsk = {
    nondet b = BALLOTS.oneOf()
    gcAsk(b)
  }
  action stepGcAck = {
    nondet m = MATCHMAKERS.oneOf()
    nondet b = BALLOTS.oneOf()
    gcAck(m, b)
  }
  action stepShutdown = {
    nondet a = ACCEPTORS.oneOf()
    shutdown(a)
  }

  action step = any {
    stepChoose, stepRegister, stepCloseMatch, stepPromise, stepPropose,
    stepAccept, stepGcAsk, stepGcAck, stepShutdown,
  }

  // Properties

  /// Safety: one value is chosen.
  val agreement = VALUES.forall(v => VALUES.forall(w => chosen(v) and chosen(w) implies v == w))

  /// The history that the matchmaker quorum `q` would give a new ballot
  /// above every registration.
  def historyOf(q: Set[str]): Set[Config] =
    history(q.map(m => { mm: m, hist: reg.get(m), w: wm.get(m) }))

  /// No retirement strands a new ballot: whatever matchmaker quorum it
  /// hears, each configuration of its history keeps a Phase-1 quorum that
  /// did not retire.
  val electable =
    MATCHMAKERS.powerset().filter(q => majority(q, MATCHMAKERS)).forall(q =>
      historyOf(q).forall(c => majority(c.exclude(retired), c)))

  /// A matchmaker holds no registration below its watermark.
  val regAboveWm = MATCHMAKERS.forall(m => reg.get(m).forall(e => e._1 >= wm.get(m)))

  val safe = agreement and electable and regAboveWm

  // Reachability controls: a check of each must find a trace.

  /// Some value is chosen.
  val someChoice = VALUES.exists(v => chosen(v))

  /// A value chosen at ballot `x` is chosen again at a higher ballot in
  /// another configuration, and an acceptor that voted for it at `x` retired.
  val choiceAboveRetired =
    VALUES.exists(v => BALLOTS.exists(b => BALLOTS.exists(x => retired.exists(a => and {
      x < b, matched.get(x), cfg.get(b) != cfg.get(x),
      chosenAt(x, v), chosenAt(b, v),
      msgs2b.contains({ acc: a, bal: x, value: v }),
    }))))
}

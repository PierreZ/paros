// -*- mode: Bluespec; -*-
/// Single-decree Paxos, after "Paxos Made Simple" §2.2: the rules that
/// `paros_consensus::decree::Decree` and `paros_consensus::acceptor::Acceptor`
/// must keep.
///
/// Where it is not §2.2, on purpose:
/// - A vote at a ballot is also a promise of it (`Vote` raises `prom`). The paper
///   lets an acceptor that voted at 3 still promise 2; paros keeps one number.
/// - An acceptor may promise the same ballot again: it repeats a lost answer.
/// - An acceptor that refuses says so, with its promise (§2.5 suggests it for
///   speed). After a refusal its proposer counts no promise, and still counts
///   votes, because a refusal takes no vote back.
/// - A refusal names no ballot. So a late refusal of an older ballot also stops
///   a decree, when it names a higher promise. That is safe: the decree only
///   proposes nothing.
/// - `every` is the second Phase-1 rule of paros: a quorum is not enough.
///
/// Every message ever sent stays in its set, so a message that is lost, late or
/// repeated needs no step here. Ballots and values are positive, and 0 stands
/// for "none".
///
/// A walk of the code gives each of its steps to this model
/// (`crates/sim/consensus-sim/src/decree.rs`), so each action takes every
/// choice as a parameter. `step` picks them for the simulator and the model
/// checkers of Quint:
///
///     quint run Decree.qnt --invariant safe
module Decree {
  type Opened = { prop: int, bal: int }
  type Promised = { acc: int, bal: int, vbal: int, vval: int }
  type Proposed = { bal: int, value: int, own: int }
  type Voted = { acc: int, bal: int, value: int }
  type Refused = { prop: int, promised: int }
  type Reported = { prop: int, bal: int, value: int }
  /// A decree in the memory of its proposer.
  type InFlight = {
    // its ballot, 0 when the proposer runs none
    bal: int,
    // the value that the proposer wants
    own: int,
    // the acceptors whose promise it counted
    promisedBy: Set[int],
    // the highest vote that a counted promise reported
    vbal: int,
    vval: int,
    // the value of its Phase 2, 0 before Phase 1 is done
    value: int,
    // the acceptors whose vote it counted
    votedBy: Set[int],
    // the highest promise that refused it, 0 when none did
    refused: int,
  }

  /// the acceptors of this run
  var acceptors: Set[int]
  /// Phase 1 is done only once every acceptor promised (`Phase1Rule`)
  var every: bool
  /// acceptor, on disk: the highest ballot that it promised or voted at
  var prom: int -> int
  /// acceptor, on disk: the ballot and the value of its last vote
  var vbal: int -> int
  var vval: int -> int
  /// proposer, on disk: the last ballot that it opened
  var last: int -> int
  /// proposer, in memory: its decree
  var decree: int -> InFlight
  /// the messages sent
  var opened: Set[Opened]
  var promises: Set[Promised]
  var proposals: Set[Proposed]
  var votes: Set[Voted]
  var refusals: Set[Refused]
  /// each choice that a proposer reported
  var reported: Set[Reported]

  pure val NO_DECREE: InFlight = {
    bal: 0, own: 0, promisedBy: Set(), vbal: 0, vval: 0, value: 0, votedBy: Set(), refused: 0,
  }

  /// A majority. Only an acceptor promises and votes, so `s` holds no other name.
  def quorum(s: Set[int]): bool = 2 * s.size() > acceptors.size()

  /// The promises of `s` end Phase 1.
  def phase1Done(s: Set[int]): bool = quorum(s) and (every implies s == acceptors)

  action start(names: Set[int], proposers: Set[int], all_promise: bool): bool = all {
    acceptors' = names,
    every' = all_promise,
    prom' = names.mapBy(_ => 0),
    vbal' = names.mapBy(_ => 0),
    vval' = names.mapBy(_ => 0),
    last' = proposers.mapBy(_ => 0),
    decree' = proposers.mapBy(_ => NO_DECREE),
    opened' = Set(),
    promises' = Set(),
    proposals' = Set(),
    votes' = Set(),
    refusals' = Set(),
    reported' = Set(),
  }
  /// The bounds of `init` and of `step`: the rules of Phase 1, the ballots, and
  /// whether an acceptor refuses and a node crashes. `docs/walk-traces.md` has
  /// the sizes that a checker finishes, and the rules that each size judges.
  pure val RULES = Set(false, true)
  pure val BALLOTS = 1.to(3)
  pure val FAULTS = true

  action init = {
    nondet rule = RULES.oneOf()
    start(Set(0, 1, 2), Set(10, 11), rule)
  }

  action keepRun = all { acceptors' = acceptors, every' = every }
  action keepAcceptors = all { prom' = prom, vbal' = vbal, vval' = vval }
  action keepProposers = all { last' = last, decree' = decree, reported' = reported }

  /// The proposer `p` opens the ballot `b` for its value `v`. No proposer used
  /// `b` before, and `b` is above each ballot that `p` used.
  action Open(p: int, b: int, v: int): bool = all {
    v > 0,
    b > last.get(p),
    not(opened.exists(o => o.bal == b)),
    last' = last.set(p, b),
    decree' = decree.set(p, { ...NO_DECREE, bal: b, own: v }),
    opened' = opened.union(Set({ prop: p, bal: b })),
    promises' = promises, proposals' = proposals, votes' = votes,
    refusals' = refusals, reported' = reported,
    keepRun, keepAcceptors,
  }

  /// The acceptor `a` promises the ballot `b`, and reports its vote.
  action Promise(a: int, b: int, vb: int, vv: int): bool = all {
    opened.exists(o => o.bal == b),
    b >= prom.get(a),
    vb == vbal.get(a),
    vv == vval.get(a),
    prom' = prom.set(a, b),
    vbal' = vbal, vval' = vval,
    promises' = promises.union(Set({ acc: a, bal: b, vbal: vb, vval: vv })),
    opened' = opened, proposals' = proposals, votes' = votes, refusals' = refusals,
    keepRun, keepProposers,
  }

  /// The acceptor `a` refuses the ballot `b` of the proposer `p`, and names its
  /// promise `n`.
  action Refuse(a: int, p: int, b: int, n: int): bool = all {
    opened.contains({ prop: p, bal: b }),
    b < prom.get(a),
    n == prom.get(a),
    refusals' = refusals.union(Set({ prop: p, promised: n })),
    opened' = opened, promises' = promises, proposals' = proposals, votes' = votes,
    keepRun, keepAcceptors, keepProposers,
  }

  /// The proposer `p` takes a promise. When Phase 1 is done, it proposes the
  /// value of the highest vote that it was told, or its own value when it was
  /// told none (the rule P2c).
  action Count(p: int, a: int, b: int, vb: int, vv: int): bool = {
    val d = decree.get(p)
    val counts = d.bal == b and d.refused == 0 and d.value == 0
    val by = d.promisedBy.union(Set(a))
    val top = if (vb > d.vbal) { vbal: vb, vval: vv } else { vbal: d.vbal, vval: d.vval }
    val value = if (not(phase1Done(by))) 0 else if (top.vbal > 0) top.vval else d.own
    all {
      promises.contains({ acc: a, bal: b, vbal: vb, vval: vv }),
      decree' = if (counts)
        decree.set(p, { ...d, promisedBy: by, vbal: top.vbal, vval: top.vval, value: value })
        else decree,
      proposals' = if (counts and value > 0)
        proposals.union(Set({ bal: b, value: value, own: d.own })) else proposals,
      last' = last, reported' = reported,
      opened' = opened, promises' = promises, votes' = votes, refusals' = refusals,
      keepRun, keepAcceptors,
    }
  }

  /// The acceptor `a` votes for the proposal of `v` at the ballot `b`, unless
  /// it promised a higher ballot.
  action Vote(a: int, b: int, v: int): bool = all {
    proposals.exists(p => p.bal == b and p.value == v),
    b >= prom.get(a),
    prom' = prom.set(a, b),
    vbal' = vbal.set(a, b),
    vval' = vval.set(a, v),
    votes' = votes.union(Set({ acc: a, bal: b, value: v })),
    opened' = opened, promises' = promises, proposals' = proposals, refusals' = refusals,
    keepRun, keepProposers,
  }

  /// The value that the proposer `p` learns is chosen when it takes a vote of `a`
  /// at the ballot `b`: its own value, with a new vote that makes a quorum or adds
  /// to one. Else 0.
  def learns(p: int, a: int, b: int): int = {
    val d = decree.get(p)
    val by = d.votedBy.union(Set(a))
    if (d.bal == b and quorum(by) and by != d.votedBy) d.value else 0
  }

  /// The proposer `p` takes the vote of `a`, and reports `told` chosen, 0 for no
  /// report. The same vote again is no report. A vote counts after a refusal
  /// too: a refusal takes no vote back.
  action CountVote(p: int, a: int, b: int, told: int): bool = {
    val d = decree.get(p)
    val counts = d.bal == b
    val by = d.votedBy.union(Set(a))
    all {
      votes.exists(v => v.acc == a and v.bal == b),
      told == learns(p, a, b),
      decree' = if (counts) decree.set(p, { ...d, votedBy: by }) else decree,
      reported' = if (told > 0)
        reported.union(Set({ prop: p, bal: b, value: told })) else reported,
      last' = last,
      opened' = opened, promises' = promises, proposals' = proposals,
      votes' = votes, refusals' = refusals,
      keepRun, keepAcceptors,
    }
  }

  /// The proposer `p` takes a refusal that names the promise `n`.
  action CountRefusal(p: int, n: int): bool = {
    val d = decree.get(p)
    all {
      refusals.contains({ prop: p, promised: n }),
      decree' = if (d.bal > 0 and n > d.bal and n > d.refused)
        decree.set(p, { ...d, refused: n }) else decree,
      last' = last, reported' = reported,
      opened' = opened, promises' = promises, proposals' = proposals,
      votes' = votes, refusals' = refusals,
      keepRun, keepAcceptors,
    }
  }

  /// The acceptor `a` crashes. Its promise and its vote are on its disk, so it
  /// loses nothing.
  action CrashAcceptor(a: int): bool = all {
    acceptors.contains(a),
    opened' = opened, promises' = promises, proposals' = proposals,
    votes' = votes, refusals' = refusals,
    keepRun, keepAcceptors, keepProposers,
  }

  /// The proposer `p` crashes: its decree is lost, its last ballot is not.
  action CrashProposer(p: int): bool = all {
    decree' = decree.set(p, NO_DECREE),
    last' = last, reported' = reported,
    opened' = opened, promises' = promises, proposals' = proposals,
    votes' = votes, refusals' = refusals,
    keepRun, keepAcceptors,
  }

  /// Each choice of a step. A message that changes nothing (a promise counted
  /// before, a refusal that is not higher) is left out: it leads to the same state.
  action step = any {
    all {
      BALLOTS.exists(b => not(opened.exists(o => o.bal == b))),
      nondet p = decree.keys().oneOf()
      nondet b = BALLOTS.filter(b => not(opened.exists(o => o.bal == b))).oneOf()
      Open(p, b, b)
    },
    all {
      opened != Set(),
      nondet a = acceptors.oneOf()
      nondet o = opened.oneOf()
      Promise(a, o.bal, vbal.get(a), vval.get(a))
    },
    all {
      FAULTS,
      opened != Set(),
      nondet a = acceptors.oneOf()
      nondet o = opened.oneOf()
      Refuse(a, o.prop, o.bal, prom.get(a))
    },
    {
      nondet p = decree.keys().oneOf()
      val d = decree.get(p)
      val fresh = promises.filter(m =>
        m.bal == d.bal and d.value == 0 and d.refused == 0 and not(d.promisedBy.contains(m.acc)))
      all {
        fresh != Set(),
        nondet m = fresh.oneOf()
        Count(p, m.acc, m.bal, m.vbal, m.vval),
      }
    },
    all {
      proposals != Set(),
      nondet a = acceptors.oneOf()
      nondet m = proposals.oneOf()
      Vote(a, m.bal, m.value)
    },
    {
      nondet p = decree.keys().oneOf()
      val d = decree.get(p)
      val fresh = votes.filter(m => m.bal == d.bal and not(d.votedBy.contains(m.acc)))
      all {
        fresh != Set(),
        nondet m = fresh.oneOf()
        CountVote(p, m.acc, m.bal, learns(p, m.acc, m.bal)),
      }
    },
    {
      nondet p = decree.keys().oneOf()
      val d = decree.get(p)
      val higher = refusals.filter(m => m.prop == p and d.bal > 0 and m.promised > d.bal and m.promised > d.refused)
      all {
        higher != Set(),
        nondet m = higher.oneOf()
        CountRefusal(p, m.promised),
      }
    },
    all { FAULTS, nondet a = acceptors.oneOf() CrashAcceptor(a) },
    all { FAULTS, nondet p = decree.keys().oneOf() CrashProposer(p) },
  }

  /// What a proposer still waits for: the acceptors that a repeated message
  /// goes to (`Decree::unanswered`).
  val waits: int -> Set[int] = decree.keys().mapBy(p => {
    val d = decree.get(p)
    if (d.bal == 0 or d.refused > 0) Set()
    else if (d.value == 0) acceptors.exclude(d.promisedBy)
    else acceptors.exclude(d.votedBy)
  })
  /// The value of the Phase 2 of each proposer, 0 when it has none.
  val proposing: int -> int = decree.keys().mapBy(p => decree.get(p).value)
  /// The ballot of the decree of each proposer, 0 when it has none.
  val running: int -> int = decree.keys().mapBy(p => decree.get(p).bal)
  /// The highest promise that refused each proposer, 0 when none did.
  val refused: int -> int = decree.keys().mapBy(p => decree.get(p).refused)

  /// The values that a quorum voted for at one ballot.
  val chosen: Set[int] = proposals
    .filter(p => quorum(votes.filter(v => v.bal == p.bal).map(v => v.acc)))
    .map(p => p.value)

  val agreement = chosen.size() <= 1
  /// A quorum voted for a reported value, at the ballot of the report.
  val reportsAreTrue = reported.forall(r =>
    quorum(votes.filter(v => v.bal == r.bal and v.value == r.value).map(v => v.acc)))
  /// An acceptor votes at no ballot above its promise.
  val promiseCoversVote = acceptors.forall(a => vbal.get(a) <= prom.get(a))
  val oneValueForEachBallot = proposals.forall(p => proposals.forall(q =>
    p.bal == q.bal implies p.value == q.value))
  /// When Phase 1 hears every acceptor, no vote is hidden from a later ballot, so
  /// two values never have votes.
  val everyVoteIsHeard = every implies votes.forall(v => votes.forall(w => v.value == w.value))
  val safe = and {
    agreement, reportsAreTrue, promiseCoversVote, oneValueForEachBallot, everyVoteIsHeard,
  }

  /// Reachability: a proposer took the value of a vote that it was told.
  val adopted = proposals.exists(p => p.value != p.own)
  /// Reachability: a refusal stopped a decree.
  val preempted = decree.keys().exists(p => decree.get(p).refused > 0)
  /// Reachability: a proposer knows that its value is chosen.
  val learned = reported != Set()
  /// Reachability: two acceptors hold votes for two values, and none is chosen.
  /// The next proposer must take the value of the higher ballot.
  val split = chosen == Set() and acceptors.exists(a => acceptors.exists(c =>
    vbal.get(a) > 0 and vbal.get(c) > vbal.get(a) and vval.get(a) != vval.get(c)))
  /// The controls of the reachability claims. This must find a run that breaks it:
  ///
  ///     quint run Decree.qnt --invariant neverSplit --max-steps 40 --max-samples 100000
  val neverAdopted = not(adopted)
  val neverSplit = not(split)
}

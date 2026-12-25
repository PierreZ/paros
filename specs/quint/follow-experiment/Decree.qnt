// -*- mode: Bluespec; -*-
/// Single-decree Paxos as `paros_consensus::decree::Decree` and
/// `paros_consensus::acceptor::Acceptor` build it, step by step.
///
/// Each action is one call of the code: an acceptor takes a `Prepare` or an
/// `Accept`, or a proposer takes an answer. A message stays in its set, so
/// it can arrive late, two times, or never. `tests/mbt.rs` replays the
/// traces of this model on the real code and compares the state after each
/// step (`quint-connect`).
///
/// The proposer of ballot `b` proposes the value `b`. The value 0 is "none".
module Decree {
  pure val ACCEPTORS = Set("a1", "a2", "a3")
  pure val BALLOTS = 1.to(3)

  type Promise = { acc: str, bal: int, vbal: int, vval: int }
  type Nack = { bal: int, promised: int }
  type Vote = { acc: str, bal: int }

  pure def quorum(s: Set[str]): bool = 2 * s.size() > ACCEPTORS.size()

  /// acceptor: the highest ballot it promised
  var prom: str -> int
  /// acceptor: the ballot and the value of its vote, 0 when it has none
  var vbal: str -> int
  var vval: str -> int
  /// the ballots that a proposer opened
  var opened: Set[int]
  /// ballot: the acceptors whose promise its proposer counted
  var promisedBy: int -> Set[str]
  /// ballot: the highest vote that a counted promise reported
  var best: int -> { vbal: int, vval: int }
  /// ballot: the value of its Phase 2, 0 before Phase 1 is done
  var value: int -> int
  /// ballot: the acceptors whose vote its proposer counted
  var acceptedBy: int -> Set[str]
  /// ballot: the highest promise that refused it, 0 when none did
  var preempted: int -> int
  /// ballot: its proposer saw its value chosen
  var chosen: int -> bool
  /// the answers sent
  var promises: Set[Promise]
  var nacks: Set[Nack]
  var votes: Set[Vote]

  action init = all {
    prom' = ACCEPTORS.mapBy(_ => 0),
    vbal' = ACCEPTORS.mapBy(_ => 0),
    vval' = ACCEPTORS.mapBy(_ => 0),
    opened' = Set(),
    promisedBy' = BALLOTS.mapBy(_ => Set()),
    best' = BALLOTS.mapBy(_ => { vbal: 0, vval: 0 }),
    value' = BALLOTS.mapBy(_ => 0),
    acceptedBy' = BALLOTS.mapBy(_ => Set()),
    preempted' = BALLOTS.mapBy(_ => 0),
    chosen' = BALLOTS.mapBy(_ => false),
    promises' = Set(),
    nacks' = Set(),
    votes' = Set(),
  }

  action keepAcceptors = all { prom' = prom, vbal' = vbal, vval' = vval }
  action keepProposers = all {
    opened' = opened, promisedBy' = promisedBy, best' = best, value' = value,
    acceptedBy' = acceptedBy, preempted' = preempted, chosen' = chosen,
  }
  action keepAnswers = all { promises' = promises, nacks' = nacks, votes' = votes }

  /// A proposer opens the ballot `b` (`Decree::new`).
  action Open = {
    nondet b = BALLOTS.oneOf()
    OpenAt(b)
  }
  action OpenAt(b: int): bool = {
    all {
      not(opened.contains(b)),
      opened' = opened.union(Set(b)),
      promisedBy' = promisedBy, best' = best, value' = value,
      acceptedBy' = acceptedBy, preempted' = preempted, chosen' = chosen,
      keepAcceptors, keepAnswers,
    }
  }

  /// The acceptor `a` takes the `Prepare` of the ballot `b`
  /// (`Acceptor::prepare`): it promises and reports its vote, or it refuses
  /// and names its promise.
  action Prepare = {
    nondet a = ACCEPTORS.oneOf()
    nondet b = BALLOTS.oneOf()
    PrepareAt(a, b)
  }
  action PrepareAt(a: str, b: int): bool = {
    all {
      opened.contains(b),
      if (b >= prom.get(a)) all {
        prom' = prom.set(a, b),
        promises' = promises.union(Set({ acc: a, bal: b, vbal: vbal.get(a), vval: vval.get(a) })),
        nacks' = nacks,
      } else all {
        prom' = prom,
        promises' = promises,
        nacks' = nacks.union(Set({ bal: b, promised: prom.get(a) })),
      },
      vbal' = vbal, vval' = vval, votes' = votes,
      keepProposers,
    }
  }

  /// The proposer of a ballot takes a promise (`Decree::on_promise`). With a
  /// quorum it selects its value: the reported value of the highest ballot,
  /// or its own (the rule P2c).
  action Promised = all {
    promises != Set(),
    nondet p = promises.oneOf()
    PromisedAt(p),
  }
  action PromisedAt(p: Promise): bool = all {
    promises.contains(p),
    val b = p.bal
    val counts = preempted.get(b) == 0 and value.get(b) == 0 and not(promisedBy.get(b).contains(p.acc))
    val by = promisedBy.get(b).union(Set(p.acc))
    val top = if (p.vbal > best.get(b).vbal) { vbal: p.vbal, vval: p.vval } else best.get(b)
    all {
      promisedBy' = if (counts) promisedBy.set(b, by) else promisedBy,
      best' = if (counts) best.set(b, top) else best,
      value' = if (counts and quorum(by)) value.set(b, if (top.vbal > 0) top.vval else b) else value,
      opened' = opened, acceptedBy' = acceptedBy, preempted' = preempted, chosen' = chosen,
      keepAcceptors, keepAnswers,
    },
  }

  /// The proposer of a ballot takes a refusal (`Decree::on_nack`).
  action Nacked = all {
    nacks != Set(),
    nondet n = nacks.oneOf()
    NackedAt(n),
  }
  action NackedAt(n: Nack): bool = all {
    nacks.contains(n),
    all {
      preempted' = if (n.promised > n.bal and n.promised > preempted.get(n.bal))
        preempted.set(n.bal, n.promised) else preempted,
      opened' = opened, promisedBy' = promisedBy, best' = best, value' = value,
      acceptedBy' = acceptedBy, chosen' = chosen,
      keepAcceptors, keepAnswers,
    },
  }

  /// The acceptor `a` takes the `Accept` of the ballot `b`
  /// (`Acceptor::admit`, then the vote): it votes, or it refuses.
  action Accept = {
    nondet a = ACCEPTORS.oneOf()
    nondet b = BALLOTS.oneOf()
    AcceptAt(a, b)
  }
  action AcceptAt(a: str, b: int): bool = {
    all {
      value.get(b) != 0,
      if (b >= prom.get(a)) all {
        prom' = prom.set(a, b),
        vbal' = vbal.set(a, b),
        vval' = vval.set(a, value.get(b)),
        votes' = votes.union(Set({ acc: a, bal: b })),
        nacks' = nacks,
      } else all {
        prom' = prom, vbal' = vbal, vval' = vval,
        votes' = votes,
        nacks' = nacks.union(Set({ bal: b, promised: prom.get(a) })),
      },
      promises' = promises,
      keepProposers,
    }
  }

  /// The proposer of a ballot takes a vote (`Decree::on_accepted`).
  action Accepted = all {
    votes != Set(),
    nondet v = votes.oneOf()
    AcceptedAt(v),
  }
  action AcceptedAt(v: Vote): bool = all {
    votes.contains(v),
    val by = acceptedBy.get(v.bal).union(Set(v.acc))
    all {
      acceptedBy' = acceptedBy.set(v.bal, by),
      chosen' = if (quorum(by)) chosen.set(v.bal, true) else chosen,
      opened' = opened, promisedBy' = promisedBy, best' = best, value' = value,
      preempted' = preempted,
      keepAcceptors, keepAnswers,
    },
  }

  action step = any { Open, Prepare, Promised, Nacked, Accept, Accepted }

  /// Safety: the ballots whose value is chosen have one value.
  val agreement = BALLOTS.forall(b => BALLOTS.forall(c =>
    chosen.get(b) and chosen.get(c) implies value.get(b) == value.get(c)))

  /// An acceptor votes at no ballot above its promise.
  val voteBelowPromise = ACCEPTORS.forall(a => vbal.get(a) <= prom.get(a))

  val safe = agreement and voteBelowPromise

  /// Reachability: a later ballot chooses the value of an earlier one.
  val adopted = BALLOTS.exists(b => chosen.get(b) and value.get(b) != b)
}

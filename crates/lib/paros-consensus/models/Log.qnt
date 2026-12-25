// -*- mode: Bluespec; -*-
/// The replicated log: MultiPaxos over many slots (Paxos Made Simple §3,
/// Compartmentalized Paxos §2.3), with the quorums of an acceptor grid
/// (Compartmentalized Paxos §3.2). These are the rules that a leader, an
/// acceptor and a learner of `paros-consensus` must keep.
///
/// Each slot is one instance of Paxos. A ballot runs one Phase 1 for all the
/// slots from its first one on, and one Phase 2 for each slot.
///
/// With matchmakers (Matchmaker Paxos §3 and §4), each ballot has its own
/// group of acceptors. It registers the group at a majority of the matchmakers,
/// which answer with the groups of the ballots below. Its Phase 1 needs a
/// quorum of each of those groups, and its Phase 2 a quorum of its own. A leader
/// moves to another group with a new ballot, and skips Phase 1 when no ballot
/// can lie between the two (§3.6, §4.4). Without matchmakers, every ballot has
/// the same group.
///
/// Where it is not the papers, on purpose:
/// - A leader that wins fills each slot that no vote was reported for, below
///   the highest slot that was, with a no-op (Paxos Made Simple §3 gives this
///   to the new leader; the grid paper is silent).
/// - A node may lose a slot that it learned when it crashes, because the code
///   does not sync a learned record. It learns the slot again. A promise and a
///   vote are never lost.
/// - A leader records each value that it proposes as a vote of its own, also when
///   it is not in the group of its ballot. Such a vote is in no quorum.
///
/// Every message ever sent stays in the state, so a message that is lost, late
/// or repeated needs no step here. A walk of the code gives each of its steps
/// to this model, so each action takes every choice as a parameter. `step`
/// picks them for the simulator and the model checkers of Quint:
///
///     quint run Log.qnt --invariant safe
module Log {
  /// The acceptors of a ballot. With no `rows` and no `cols`, a quorum of each
  /// phase is a majority. Else a Phase-1 quorum holds a row of the grid, and a
  /// Phase-2 quorum holds a column.
  type Group = { members: Set[int], rows: Set[Set[int]], cols: Set[Set[int]] }
  type Vote = { bal: int, cmd: int }
  type Report = { slot: int, bal: int, cmd: int }
  /// A ballot: who opened it, its acceptors, the groups whose promises it needs,
  /// the first slot of its Phase 1, its stage, the first slot with no value to
  /// recover, the slot of its next new command, and the values to recover: the
  /// votes that its promises reported, or the rounds of the ballot that it moved
  /// from. The stages: it "matches" (asks the matchmakers), "asks" for promises,
  /// "leads", or "ended".
  type Ballot = {
    owner: int, group: Group, prior: Set[Group], first: int, stage: str, front: int, next: int,
    heard: int -> Vote,
  }
  /// The value that a ballot proposed at a slot, and who voted for it.
  type Round = { cmd: int, by: Set[int] }

  /// The command that changes nothing.
  pure val NOOP = 0
  pure val NO_VOTES: int -> Vote = Map()

  /// the acceptors of every ballot when there is no matchmaker
  var fixed: Group
  /// the matchmakers: none, or a set whose majorities are its quorums
  var matchmakers: Set[int]
  /// matchmaker: the ballots that it registered
  var registry: int -> Set[int]
  /// ballot: the ballots below it that each matchmaker answered it
  var answers: int -> (int -> Set[int])
  /// acceptor: its promise, 0 for none
  var prom: int -> int
  /// acceptor: its last vote in each slot
  var votes: int -> (int -> Vote)
  /// node: the value of each slot that it learned
  var learned: int -> (int -> int)
  /// every ballot that a node opened
  var ballots: int -> Ballot
  /// ballot: what each acceptor that promised it reported
  var promises: int -> (int -> Set[Report])
  /// a ballot and a slot: the round
  var rounds: (int, int) -> Round
  /// every value that a Phase-2 quorum chose, with its slot
  var chosen: Set[{ slot: int, cmd: int }]

  pure def max(s: Set[int], least: int): int = s.fold(least, (m, x) => if (x > m) x else m)
  pure def majority(g: Group, who: Set[int]): bool =
    2 * who.intersect(g.members).size() > g.members.size()
  pure def phase1(g: Group, who: Set[int]): bool =
    if (g.rows == Set()) majority(g, who) else g.rows.exists(row => row.subseteq(who))
  pure def phase2(g: Group, who: Set[int]): bool =
    if (g.cols == Set()) majority(g, who) else g.cols.exists(col => col.subseteq(who))

  /// Every slot below `slot` is chosen.
  def closedBelow(slot: int): bool = 0.to(slot - 1).forall(s => chosen.exists(c => c.slot == s))
  /// The votes of the acceptor `a` from the slot `first` on.
  def reports(a: int, first: int): Set[Report] = {
    val mine = votes.get(a)
    mine.keys().filter(s => s >= first).map(s =>
      { slot: s, bal: mine.get(s).bal, cmd: mine.get(s).cmd })
  }
  /// The ballots with the ones of the node `n` ended.
  def ended(n: int): int -> Ballot =
    ballots.keys().mapBy(b => {
      val ballot = ballots.get(b)
      if (ballot.owner == n) { ...ballot, stage: "ended" } else ballot
    })

  /// The initial state: nothing happened.
  action start(names: Set[int], quorums: Group, helpers: Set[int]): bool = all {
    fixed' = quorums,
    matchmakers' = helpers,
    registry' = helpers.mapBy(_ => Set()),
    answers' = Map(),
    prom' = names.mapBy(_ => 0),
    votes' = names.mapBy(_ => NO_VOTES),
    learned' = names.mapBy(_ => Map()),
    ballots' = Map(),
    promises' = Map(),
    rounds' = Map(),
    chosen' = Set(),
  }

  action keepAcceptors = all { prom' = prom, votes' = votes }
  action keepMatchmakers = all {
    fixed' = fixed, matchmakers' = matchmakers, registry' = registry, answers' = answers,
  }

  /// The node `p` picks the group `g` for its new ballot `b`, and asks the
  /// matchmakers. What it leads goes on.
  action Select(p: int, b: int, g: Group): bool = all {
    matchmakers != Set(),
    not(ballots.keys().contains(b)),
    ballots' = ballots.put(b, {
      owner: p, group: g, prior: Set(), first: 0, stage: "matches", front: 0, next: 0,
      heard: NO_VOTES,
    }),
    answers' = answers.put(b, Map()),
    fixed' = fixed, matchmakers' = matchmakers, registry' = registry,
    learned' = learned, promises' = promises, rounds' = rounds, chosen' = chosen,
    keepAcceptors,
  }

  /// The matchmaker `m` registers the ballot `b`, unless it holds one at `b` or
  /// above. It answers with the ballots that it holds.
  action Register(m: int, b: int): bool = all {
    ballots.keys().contains(b),
    registry.get(m).forall(held => held < b),
    registry' = registry.setBy(m, held => held.union(Set(b))),
    answers' = answers.setBy(b, told => told.put(m, registry.get(m))),
    fixed' = fixed, matchmakers' = matchmakers,
    learned' = learned, ballots' = ballots, promises' = promises, rounds' = rounds,
    chosen' = chosen, keepAcceptors,
  }

  /// `prior` has the group of each ballot that some majority of the matchmakers
  /// answered to the ballot `b`.
  def matched(b: int, prior: Set[Group]): bool =
    answers.get(b).keys().powerset().exists(who => and {
      2 * who.size() > matchmakers.size(),
      prior == who.map(m => answers.get(b).get(m)).flatten().map(x => ballots.get(x).group),
    })

  /// The node `p` opens Phase 1 of the ballot `b`: it asks the groups `prior` for
  /// the votes of every slot from `first` on. Each slot below is chosen. It is
  /// its own first acceptor, and what it led before ends.
  action Prepare(p: int, b: int, first: int, prior: Set[Group]): bool = all {
    prom.get(p) < b,
    closedBelow(first),
    or {
      all {
        matchmakers == Set(),
        not(ballots.keys().contains(b)),
        prior == Set(fixed),
      },
      all {
        ballots.keys().contains(b),
        ballots.get(b).owner == p,
        ballots.get(b).stage == "matches",
        matched(b, prior),
      },
    },
    val mine = if (matchmakers == Set()) fixed else ballots.get(b).group
    ballots' = ended(p).put(b, {
      owner: p, group: mine, prior: prior, first: first, stage: "asks", front: first, next: first,
      heard: NO_VOTES,
    }),
    prom' = prom.set(p, b),
    promises' = promises.put(b, Map(p -> reports(p, first))),
    votes' = votes, learned' = learned, rounds' = rounds, chosen' = chosen, keepMatchmakers,
  }

  /// The ballot after `b`: no ballot lies between the two.
  pure def after(b: int): int = b + 1

  /// The leader of the ballot `b` moves to the ballot after it, with no Phase 1
  /// to wait for: no ballot lies between the two, so the only new votes below
  /// the new one are for what `b` proposed. It proposes those values again,
  /// and its new commands go on from `front`, the slot of its next one. The
  /// groups `prior` get the ballot too, so that they refuse a lower one.
  action Move(b: int, front: int, prior: Set[Group]): bool = all {
    ballots.keys().contains(b),
    ballots.keys().contains(after(b)),
    val old = ballots.get(b)
    val new = ballots.get(after(b))
    all {
      old.stage == "leads",
      new.owner == old.owner,
      prom.get(old.owner) < after(b),
      front == old.next,
      ballots' = ended(old.owner).set(after(b), {
        ...new, prior: prior, first: front, stage: "leads", front: front, next: front,
        heard: rounds.keys().filter(r => r._1 == b).map(r => r._2)
          .mapBy(s => { bal: b, cmd: rounds.get((b, s)).cmd }),
      }),
      prom' = prom.set(old.owner, after(b)),
      promises' = promises.put(after(b), Map(old.owner -> reports(old.owner, front))),
    },
    matched(after(b), prior),
    votes' = votes, learned' = learned, rounds' = rounds, chosen' = chosen, keepMatchmakers,
  }

  /// The acceptor `a` promises the ballot `b`, and reports `told`: each vote
  /// that it holds from the first slot of the ballot on.
  action Promise(a: int, b: int, first: int, told: Set[Report]): bool = all {
    promises.keys().contains(b),
    prom.get(a) < b,
    first == ballots.get(b).first,
    told == reports(a, first),
    prom' = prom.set(a, b),
    promises' = promises.setBy(b, sent => sent.put(a, told)),
    votes' = votes, learned' = learned, ballots' = ballots, rounds' = rounds, chosen' = chosen,
    keepMatchmakers,
  }

  /// The highest vote of each slot in the promises of `who` at the ballot `b`.
  def highest(b: int, who: Set[int]): int -> Vote = {
    val told = who.map(a => promises.get(b).get(a)).flatten()
    told.map(r => r.slot).mapBy(s =>
      told.filter(r => r.slot == s).fold({ bal: 0, cmd: NOOP }, (top, r) =>
        if (r.bal > top.bal) { bal: r.bal, cmd: r.cmd } else top))
  }

  /// The ballot `b` ends its Phase 1 on the promises of `who`, a Phase-1 quorum
  /// of each group that it asked. Its new commands start at `front`, above every
  /// slot that a promise reported a vote for.
  action Win(b: int, who: Set[int], front: int): bool = all {
    ballots.keys().contains(b),
    ballots.get(b).stage == "asks",
    who.subseteq(promises.get(b).keys()),
    ballots.get(b).prior.forall(g => phase1(g, who)),
    val heard = highest(b, who)
    all {
      front == max(heard.keys().map(s => s + 1), ballots.get(b).first),
      ballots' = ballots.setBy(b, old =>
        { ...old, stage: "leads", front: front, next: front, heard: heard }),
    },
    learned' = learned, promises' = promises, rounds' = rounds,
    chosen' = chosen, keepAcceptors, keepMatchmakers,
  }

  /// The ballot `b` proposes `cmd` at the slot `s`, one time. Below its front,
  /// that is the value to recover, or a no-op when there is none and its Phase 1
  /// asked for the slot. From its front on, it is any command, in the next slot.
  action Propose(b: int, s: int, cmd: int): bool = all {
    ballots.keys().contains(b),
    not(rounds.keys().contains((b, s))),
    val ballot = ballots.get(b)
    all {
      ballot.stage == "leads",
      if (s >= ballot.front) s == ballot.next
      else if (ballot.heard.keys().contains(s)) cmd == ballot.heard.get(s).cmd
      else s >= ballot.first and cmd == NOOP,
      ballots' = if (s >= ballot.front) ballots.set(b, { ...ballot, next: s + 1 }) else ballots,
    },
    rounds' = rounds.put((b, s), { cmd: cmd, by: Set() }),
    learned' = learned, promises' = promises, chosen' = chosen, keepAcceptors, keepMatchmakers,
  }

  /// The acceptor `a` votes for the value `cmd` that the ballot `b` proposed at
  /// the slot `s`. It is in the group of the ballot, or it leads the ballot.
  action Accept(a: int, b: int, s: int, cmd: int): bool = all {
    rounds.keys().contains((b, s)),
    ballots.get(b).group.members.contains(a) or a == ballots.get(b).owner,
    prom.get(a) <= b,
    val round = rounds.get((b, s))
    val by = round.by.union(Set(a))
    all {
      cmd == round.cmd,
      rounds' = rounds.set((b, s), { ...round, by: by }),
      chosen' = if (phase2(ballots.get(b).group, by)) chosen.union(Set({ slot: s, cmd: cmd }))
        else chosen,
    },
    prom' = prom.set(a, b),
    votes' = votes.setBy(a, mine => mine.put(s, { bal: b, cmd: cmd })),
    learned' = learned, ballots' = ballots, promises' = promises, keepMatchmakers,
  }

  /// The node `n` learns that `cmd` is chosen at the slot `s`.
  action Learn(n: int, s: int, cmd: int): bool = all {
    chosen.contains({ slot: s, cmd: cmd }),
    learned' = learned.setBy(n, mine => mine.put(s, cmd)),
    ballots' = ballots, promises' = promises, rounds' = rounds,
    chosen' = chosen, keepAcceptors, keepMatchmakers,
  }

  /// The leader `n` stops leading.
  action StepDown(n: int): bool = all {
    ballots.keys().exists(b => ballots.get(b).owner == n and ballots.get(b).stage == "leads"),
    ballots' = ended(n),
    learned' = learned, promises' = promises, rounds' = rounds,
    chosen' = chosen, keepAcceptors, keepMatchmakers,
  }

  /// The node `n` crashes and starts again. Its ballots end, and it no longer
  /// knows the slots `lost`. It knows every slot below `upto`.
  action Restart(n: int, upto: int, lost: Set[int]): bool = all {
    val mine = learned.get(n)
    all {
      0.to(upto - 1).forall(s => mine.keys().contains(s)),
      lost.forall(s => s >= upto and mine.keys().contains(s)),
      learned' = learned.set(n, mine.keys().exclude(lost).mapBy(s => mine.get(s))),
    },
    ballots' = ended(n),
    promises' = promises, rounds' = rounds, chosen' = chosen, keepAcceptors, keepMatchmakers,
  }

  /// The node that leads `b`, for a view: whether `n` leads, and with what.
  def leads(n: int): int =
    max(ballots.keys().filter(b =>
      ballots.get(b).owner == n and ballots.get(b).stage == "leads"), 0)

  /// The bounds of `init` and of `step`. `docs/walk-traces.md` has the sizes that
  /// a checker finishes, and the rules that each size judges.
  pure val NODES = 1.to(3)
  /// The node that opens each ballot.
  pure val OWNERS = Map(1 -> 1, 2 -> 2, 3 -> 3)
  pure val SLOTS = 0.to(1)
  pure val STARTS = SLOTS.union(SLOTS.map(s => s + 1))
  /// With no matchmaker, every ballot has the first group.
  pure val MATCHMAKERS: Set[int] = Set()
  pure def group(names: Set[int]): Group = { members: names, rows: Set(), cols: Set() }
  pure val FIRST = group(NODES)
  pure val GROUPS = Set(FIRST)

  action init = start(NODES, FIRST, MATCHMAKERS)

  /// The command that the ballot `b` recovers at the slot `s`. Its new commands
  /// have its own number, so two ballots never propose the same one.
  def heardAt(b: int, s: int): Set[int] = {
    val heard = ballots.get(b).heard
    heard.keys().filter(t => t == s).map(t => heard.get(t).cmd)
  }

  /// What the ballot `b` can hear from the matchmakers.
  def heardOf(b: int): Set[Set[Group]] =
    if (answers.keys().contains(b))
      answers.get(b).keys().powerset().map(who =>
        who.map(m => answers.get(b).get(m)).flatten().map(x => ballots.get(x).group))
    else Set(Set(FIRST))

  /// One step of anybody, for the checkers. A step that changes nothing is not a
  /// step here, and a crash loses no learned slot.
  action step = any {
    {
      nondet b = OWNERS.keys().oneOf()
      nondet g = GROUPS.oneOf()
      Select(OWNERS.get(b), b, g)
    },
    all {
      matchmakers != Set(),
      nondet b = OWNERS.keys().oneOf()
      nondet m = matchmakers.oneOf()
      Register(m, b)
    },
    {
      nondet b = OWNERS.keys().oneOf()
      nondet first = STARTS.oneOf()
      nondet prior = heardOf(b).oneOf()
      Prepare(OWNERS.get(b), b, first, prior)
    },
    all {
      matchmakers != Set(),
      ballots.keys() != Set(),
      nondet b = ballots.keys().oneOf()
      nondet prior = heardOf(after(b)).oneOf()
      nondet front = STARTS.oneOf()
      Move(b, front, prior)
    },
    all {
      ballots.keys() != Set(),
      nondet b = ballots.keys().oneOf()
      nondet a = prom.keys().oneOf()
      Promise(a, b, ballots.get(b).first, reports(a, ballots.get(b).first))
    },
    all {
      ballots.keys() != Set(),
      nondet b = ballots.keys().oneOf()
      nondet who = (if (promises.keys().contains(b)) promises.get(b).keys() else Set()).powerset().oneOf()
      nondet front = STARTS.oneOf()
      Win(b, who, front)
    },
    all {
      ballots.keys() != Set(),
      nondet b = ballots.keys().oneOf()
      nondet s = SLOTS.oneOf()
      nondet cmd = Set(NOOP, b).union(heardAt(b, s)).oneOf()
      Propose(b, s, cmd)
    },
    all {
      rounds.keys() != Set(),
      nondet round = rounds.keys().oneOf()
      nondet a = prom.keys().oneOf()
      all {
        not(rounds.get(round).by.contains(a)),
        Accept(a, round._1, round._2, rounds.get(round).cmd),
      }
    },
    {
      nondet n = prom.keys().oneOf()
      all {
        ballots.keys().exists(b => ballots.get(b).owner == n and ballots.get(b).stage != "ended"),
        Restart(n, 0, Set()),
      }
    },
  }

  /// One value is chosen in each slot.
  val agreement = chosen.map(c => c.slot).size() == chosen.size()
  /// A node knows only chosen values.
  val learnedChosen = learned.keys().forall(n => learned.get(n).keys().forall(s =>
    chosen.contains({ slot: s, cmd: learned.get(n).get(s) })))
  val safe = agreement and learnedChosen

  /// The states that some walk must reach: a ballot proposed again the vote of
  /// an earlier one, it filled a gap with a no-op, and a slot is chosen above
  /// one that is not.
  val recovered = rounds.keys().exists(r => {
    val ballot = ballots.get(r._1)
    ballot.heard.keys().contains(r._2)
  })
  val filled = rounds.keys().exists(r => {
    val ballot = ballots.get(r._1)
    r._2 < ballot.front and not(ballot.heard.keys().contains(r._2))
  })
  /// A leader moved to its next ballot with a value to propose again, and a ballot
  /// recovered a vote of acceptors that are not in its group.
  val carried = rounds.keys().exists(r => {
    val ballot = ballots.get(r._1)
    ballot.heard.keys().contains(r._2) and ballot.first > r._2
  })
  val crossed = rounds.keys().exists(r => {
    val ballot = ballots.get(r._1)
    ballot.heard.keys().contains(r._2) and not(ballot.prior.contains(ballot.group))
  })
  val ahead = chosen.exists(c => not(closedBelow(c.slot)))

  /// The controls of the reachability claims: `quint run --invariant neverFilled`
  /// must find a run that breaks it.
  val neverRecovered = not(recovered)
  val neverFilled = not(filled)
  val neverAhead = not(ahead)
  val neverCarried = not(carried)
  val neverCrossed = not(crossed)
}

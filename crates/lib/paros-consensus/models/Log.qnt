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
/// the same group. The set of the matchmakers may change too (§6): `Handover.qnt`
/// has the rules of that, and this model takes what it promises.
///
/// Where it is not the papers, on purpose:
/// - A leader that wins fills each slot that no vote was reported for, below
///   the highest slot that was, with a no-op (Paxos Made Simple §3 gives this
///   to the new leader; the grid paper is silent).
/// - A node may lose a slot that it learned when it crashes, because the code
///   does not sync a learned record. It learns the slot again. A promise and a
///   vote are never lost.
/// - After a move, a leader decides nothing before `Cover`, and Matchmaker Paxos §4.4
///   does not wait. This model lets a node learn such a value, because the wait is for
///   the reads, which are not here yet.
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
  /// Phase-2 quorum holds a column. Its `learners` keep the log, and a slot is
  /// kept for good when `keep` of them hold it.
  type Group = {
    members: Set[int], rows: Set[Set[int]], cols: Set[Set[int]], learners: Set[int], keep: int,
  }
  type Vote = { bal: int, cmd: int }
  type Report = { slot: int, bal: int, cmd: int }
  /// A ballot: who opened it, its acceptors, the groups whose promises it needs,
  /// the slot that its Phase 1 asked from, the first slot that it still needs
  /// (a floor that its owner learns of raises it), its stage, the first slot with no value to
  /// recover, the slot of its next new command, and the values to recover: the
  /// votes that its promises reported, or the rounds of the ballot that it moved
  /// from. The stages: it "matches" (asks the matchmakers), "asks" for promises,
  /// "leads", or "ended". And whether it ever led, and whether each group that it
  /// asked promised it: a ballot that a leader moved to leads before that.
  type Ballot = {
    owner: int, group: Group, prior: Set[Group], asked: int, first: int, stage: str, front: int,
    next: int, heard: int -> Vote, won: bool, covered: bool,
  }
  /// A matchmaker in a generation of the set.
  type Seat = (int, int)
  /// The answer of a matchmaker: the ballots that it held, and its floor.
  type Answer = { held: Set[int], floor: int }
  /// The votes that an acceptor told a ballot of, and the first slot that it did
  /// not tell yet: `END` when it told all.
  type Told = { votes: Set[Report], next: int }
  /// The part of the promise of the acceptor `a` below the slot `upto`.
  type Page = { a: int, upto: int }
  /// The value that a ballot proposed at a slot, and who voted for it.
  type Round = { cmd: int, by: Set[int] }

  /// The command that changes nothing.
  pure val NOOP = 0
  /// The end of the log.
  pure val END = -1
  pure val NO_VOTES: int -> Vote = Map()

  /// the acceptors of every ballot when there is no matchmaker
  var fixed: Group
  /// generation: the set of the matchmakers, whose majorities are its quorums.
  /// The first one is empty when there is no matchmaker
  var sets: int -> Set[int]
  /// the seats that take no request any more
  var stopped: Set[Seat]
  /// seat: the ballots that it registered
  var registry: Seat -> Set[int]
  /// seat: it forgot every ballot below this one, and takes none
  var forgot: Seat -> int
  /// ballot: the answer of each seat that registered it
  var answers: int -> (Seat -> Answer)
  /// the ballots that asked the matchmakers to forget the ballots below them
  var collects: Set[int]
  /// acceptor: its promise, 0 for none
  var prom: int -> int
  /// acceptor: its last vote in each slot
  var votes: int -> (int -> Vote)
  /// acceptor: the first slot that it still votes in and reports
  var floors: int -> int
  /// node: the value of each slot that it learned
  var learned: int -> (int -> int)
  /// node: it said that it holds each slot below this one, for good, or until
  /// it loses its store
  var reported: int -> int
  /// the stores that a learner lost: what each one said to a ballot that led
  /// then. The leader of that ballot can still count it, and no later one does.
  /// This allows more than the code: a ballot that led counts it here also when
  /// the store never answered that ballot
  var losses: Set[{ node: int, bal: int, upto: int }]
  /// the nodes that shut down for good
  var gone: Set[int]
  /// every ballot that a node opened
  var ballots: int -> Ballot
  /// ballot: what each acceptor that promised it reported
  var promises: int -> (int -> Told)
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
  /// The votes of the acceptor `a` from the slot `first` on, below `upto`.
  def reports(a: int, first: int, upto: int): Set[Report] = {
    val mine = votes.get(a)
    mine.keys().filter(s => s >= first and (upto == END or s < upto)).map(s =>
      { slot: s, bal: mine.get(s).bal, cmd: mine.get(s).cmd })
  }
  /// The ballots with the ones of the node `n` ended.
  def ended(n: int): int -> Ballot =
    ballots.keys().mapBy(b => {
      val ballot = ballots.get(b)
      if (ballot.owner == n) { ...ballot, stage: "ended" } else ballot
    })

  /// Whether there is no matchmaker.
  val alone = sets.get(0) == Set()
  /// The last seat of the matchmaker `m`.
  def seatOf(m: int): Seat = (max(registry.keys().filter(k => k._2 == m).map(k => k._1), 0), m)
  /// The matchmaker `m` takes requests.
  def serves(m: int): bool =
    registry.keys().contains(seatOf(m)) and not(stopped.contains(seatOf(m)))
  /// The floor that the matchmaker `m` has, 0 for one that never served.
  def ownFloor(m: int): int =
    if (registry.keys().contains(seatOf(m))) forgot.get(seatOf(m)) else 0
  /// A majority of the generation `gen` is in `who`.
  def most(gen: int, who: Set[int]): bool =
    2 * who.intersect(sets.get(gen)).size() > sets.get(gen).size()

  /// The initial state: nothing happened.
  action start(names: Set[int], quorums: Group, helpers: Set[int]): bool = all {
    fixed' = quorums,
    sets' = Map(0 -> helpers),
    stopped' = Set(),
    registry' = helpers.map(m => (0, m)).mapBy(_ => Set()),
    forgot' = helpers.map(m => (0, m)).mapBy(_ => 0),
    answers' = Map(),
    collects' = Set(),
    prom' = names.mapBy(_ => 0),
    votes' = names.mapBy(_ => NO_VOTES),
    floors' = names.mapBy(_ => 0),
    learned' = names.mapBy(_ => Map()),
    reported' = names.mapBy(_ => 0),
    losses' = Set(),
    gone' = Set(),
    ballots' = Map(),
    promises' = Map(),
    rounds' = Map(),
    chosen' = Set(),
  }

  action keepAcceptors = all { prom' = prom, votes' = votes, floors' = floors }
  action keepLearners = all { learned' = learned, reported' = reported, losses' = losses, gone' = gone }
  action keepMatchmakers = all {
    fixed' = fixed, sets' = sets, stopped' = stopped, registry' = registry, forgot' = forgot,
    answers' = answers, collects' = collects,
  }

  /// The node `p` picks the group `g` for its new ballot `b`, and asks the
  /// matchmakers. What it leads goes on.
  action Select(p: int, b: int, g: Group): bool = all {
    not(alone),
    not(ballots.keys().contains(b)),
    ballots' = ballots.put(b, {
      owner: p, group: g, prior: Set(), asked: 0, first: 0, stage: "matches", front: 0, next: 0,
      heard: NO_VOTES, won: false, covered: false,
    }),
    answers' = answers.put(b, Map()),
    fixed' = fixed, sets' = sets, stopped' = stopped, registry' = registry, forgot' = forgot,
    collects' = collects, keepLearners, promises' = promises, rounds' = rounds, chosen' = chosen,
    keepAcceptors,
  }

  /// The matchmaker `m` registers the ballot `b`, unless it holds one at `b` or
  /// above, or it forgot the ballots there, or a node of the group is gone. It
  /// answers with the ballots that it holds.
  action Register(m: int, b: int): bool = all {
    ballots.keys().contains(b),
    serves(m),
    registry.get(seatOf(m)).forall(held => held < b),
    forgot.get(seatOf(m)) <= b,
    ballots.get(b).group.members.intersect(gone) == Set(),
    val seat = seatOf(m)
    all {
      registry' = registry.setBy(seat, held => held.union(Set(b))),
      answers' = answers.setBy(b, told =>
        told.put(seat, { held: registry.get(seat), floor: forgot.get(seat) })),
    },
    fixed' = fixed, sets' = sets, stopped' = stopped, forgot' = forgot, collects' = collects,
    ballots' = ballots, promises' = promises, rounds' = rounds,
    chosen' = chosen, keepAcceptors, keepLearners,
  }

  /// The matchmaker `m` serves no more in the generation `gen`.
  action Stop(m: int, gen: int): bool = all {
    seatOf(m) == (gen, m),
    serves(m),
    stopped' = stopped.union(Set((gen, m))),
    fixed' = fixed, sets' = sets, registry' = registry, forgot' = forgot, answers' = answers,
    collects' = collects, ballots' = ballots, promises' = promises, rounds' = rounds,
    chosen' = chosen, keepAcceptors, keepLearners,
  }

  /// The matchmaker `m` serves in the generation `gen`, whose set is `members`.
  /// It has the floor `floor`, and holds the ballots `held`. This is what
  /// `Handover.qnt` promises of a new set: each generation has one set, a majority
  /// of the generation before stopped, and the state is what they held.
  action Serve(m: int, gen: int, members: Set[int], floor: int, held: Set[int]): bool = all {
    members.contains(m),
    seatOf(m)._1 < gen,
    sets.keys().contains(gen - 1),
    sets.keys().contains(gen) implies sets.get(gen) == members,
    stopped.filter(seat => seat._1 == gen - 1).powerset().exists(from => and {
      most(gen - 1, from.map(seat => seat._2)),
      floor == max(from.map(seat => forgot.get(seat)), ownFloor(m)),
      held == from.map(seat => registry.get(seat)).flatten().filter(b => b >= floor),
    }),
    sets' = sets.put(gen, members),
    registry' = registry.put((gen, m), held),
    forgot' = forgot.put((gen, m), floor),
    fixed' = fixed, stopped' = stopped, answers' = answers, collects' = collects,
    ballots' = ballots, promises' = promises, rounds' = rounds, chosen' = chosen,
    keepAcceptors, keepLearners,
  }

  /// The matchmaker `m` answered the ballot `x` in the generation `gen`, or still
  /// can.
  def answering(gen: int, m: int, x: int): bool = {
    val seat = (gen, m)
    or {
      answers.get(x).keys().contains(seat),
      not(registry.keys().contains(seat)),
      and {
        serves(m),
        seatOf(m) == seat,
        forgot.get(seat) <= x,
        registry.get(seat).forall(held => held < x),
      },
    }
  }
  /// The ballot `x` can never open its Phase 1: the matchmakers that answered it,
  /// or still can, are no majority.
  def stuck(x: int): bool =
    sets.keys().forall(gen => not(most(gen, sets.get(gen).filter(m => answering(gen, m, x)))))

  /// The floors that the matchmakers `who` can have told the ballot `b`: the highest
  /// one of their answers, and each higher one that they have now. An answer comes in
  /// pages, so a late page can have the floor that its matchmaker has now.
  def toldFloors(b: int, who: Set[Seat]): Set[int] = {
    val least = max(who.map(seat => answers.get(b).get(seat).floor), 0)
    val later = who.map(seat => forgot.get(seat)).filter(f => least < f and f <= b)
    later.union(Set(least))
  }

  /// The ballot `b` does not need the promises of the group `g`: each ballot that
  /// told it of the group is stuck, or its owner is in `who`, the nodes that
  /// promised `b`, and it never led. So none of them ever chose a value, and none
  /// will. A ballot below a floor does not count, as in `matched`: the matchmakers
  /// forget it only after a leader above it covered it. The code is stricter: its
  /// pages leave records out, so it keeps a group that it knows from a ballot below
  /// the floor.
  def unused(b: int, g: Group, who: Set[int]): bool = and {
    not(alone),
    val told = answers.get(b).keys()
    val floor = max(toldFloors(b, told), 0)
    told.map(seat => answers.get(b).get(seat).held).flatten()
      .filter(x => floor <= x and ballots.get(x).group == g)
      .forall(x => stuck(x) or (not(ballots.get(x).won) and who.contains(ballots.get(x).owner))),
  }

  /// `prior` has the group of each ballot that some majority of one set of
  /// matchmakers answered to the ballot `b`. It may leave out a group that `spare`
  /// allows. A ballot below a floor of the answers does not count.
  def matched(b: int, prior: Set[Group], spare: Group => bool): bool =
    sets.keys().exists(gen =>
      answers.get(b).keys().filter(seat => seat._1 == gen).powerset().exists(who => {
        and {
          most(gen, who.map(seat => seat._2)),
          toldFloors(b, who).exists(floor => {
            val named = who.map(seat => answers.get(b).get(seat).held).flatten().filter(x => floor <= x)
              .map(x => ballots.get(x).group)
            prior.subseteq(named) and named.exclude(prior).forall(g => spare(g))
          }),
        }
      }))

  /// The node `p` opens Phase 1 of the ballot `b`: it asks the groups `prior` for
  /// the votes of every slot from `first` on, its own first slot. It is
  /// its own first acceptor, and what it led before ends.
  action Prepare(p: int, b: int, first: int, prior: Set[Group]): bool = all {
    prom.get(p) < b,
    first == floors.get(p),
    or {
      all {
        alone,
        not(ballots.keys().contains(b)),
        prior == Set(fixed),
      },
      all {
        ballots.keys().contains(b),
        ballots.get(b).owner == p,
        ballots.get(b).stage == "matches",
        matched(b, prior, g => unused(b, g, Set(p))),
      },
    },
    val mine = if (alone) fixed else ballots.get(b).group
    ballots' = ended(p).put(b, {
      owner: p, group: mine, prior: prior, asked: first, first: first, stage: "asks", front: first, next: first,
      heard: NO_VOTES, won: false, covered: false,
    }),
    prom' = prom.set(p, b),
    promises' = promises.put(b, Map(p -> { votes: reports(p, first, END), next: END })),
    votes' = votes, floors' = floors, rounds' = rounds, chosen' = chosen, keepMatchmakers,
    keepLearners,
  }

  /// The ballot after `b`: no ballot lies between the two.
  pure def after(b: int): int = b + 1

  /// The leader of the ballot `b` moves to the ballot after it, with no Phase 1
  /// to wait for: no ballot lies between the two, so the only new votes below
  /// the new one are for what `b` proposed. It proposes those values again,
  /// and its new commands go on from `front`, the slot of its next one. It
  /// waits until each slot that it recovers has its round, and until the move before
  /// is covered. The other groups `prior` must still promise the ballot (`Cover`).
  /// The new ballot is not open yet, because the promise of its owner is below it.
  action Move(b: int, front: int, prior: Set[Group]): bool = all {
    ballots.keys().contains(b),
    ballots.keys().contains(after(b)),
    val old = ballots.get(b)
    val new = ballots.get(after(b))
    all {
      old.stage == "leads",
      new.owner == old.owner,
      prom.get(old.owner) < after(b),
      old.covered,
      front == old.next,
      max(Set(old.first), floors.get(old.owner)).to(old.front - 1).forall(s =>
        rounds.keys().contains((b, s)) or chosen.exists(c => c.slot == s)),
      ballots' = ended(old.owner).set(after(b), {
        ...new, prior: prior, asked: front, first: front, stage: "leads", front: front, next: front, won: true,
        heard: rounds.keys().filter(r => r._1 == b).map(r => r._2)
          .mapBy(s => { bal: b, cmd: rounds.get((b, s)).cmd }),
      }),
      prom' = prom.set(old.owner, after(b)),
      promises' = promises.put(after(b), Map(old.owner -> { votes: reports(old.owner, front, END), next: END })),
    },
    matched(after(b), prior, g => or {
      g == ballots.get(after(b)).group,
      unused(after(b), g, Set(ballots.get(b).owner)),
    }),
    votes' = votes, floors' = floors, rounds' = rounds, chosen' = chosen, keepMatchmakers,
    keepLearners,
  }

  /// Each group that the ballot `b` asked promised it, or voted for it: no ballot
  /// below it can choose any more.
  action Cover(b: int): bool = all {
    ballots.keys().contains(b),
    ballots.get(b).stage == "leads",
    not(ballots.get(b).covered),
    val who = promises.get(b).keys().union(
      rounds.keys().filter(r => r._1 == b).map(r => rounds.get(r).by).flatten())
    ballots.get(b).prior.forall(g => phase1(g, who)),
    ballots' = ballots.setBy(b, old => { ...old, covered: true }),
    promises' = promises, rounds' = rounds, chosen' = chosen, keepAcceptors, keepLearners,
    keepMatchmakers,
  }

  /// The acceptor `a` promises the ballot `b`, and reports `told`: each vote that
  /// it holds from the slot `first` on, below `upto`. A long report comes in more
  /// than one page. A page that leaves a gap after the ones before counts for
  /// nothing.
  action Promise(a: int, b: int, first: int, upto: int, told: Set[Report]): bool = all {
    not(gone.contains(a)),
    promises.keys().contains(b),
    prom.get(a) <= b,
    floors.get(a) <= first,
    ballots.get(b).asked <= first,
    told == reports(a, first, upto),
    prom' = prom.set(a, b),
    promises' = promises.setBy(b, sent => {
      val before = if (sent.keys().contains(a)) sent.get(a) else { votes: Set(), next: 0 }
      if (before.next == END or max(Set(before.next), ballots.get(b).first) < first)
        sent.put(a, before)
      else sent.put(a, { votes: before.votes.union(told), next: upto })
    }),
    votes' = votes, floors' = floors, ballots' = ballots, rounds' = rounds, chosen' = chosen,
    keepMatchmakers, keepLearners,
  }

  /// The highest vote of each slot in the promises of `who` at the ballot `b`,
  /// and in the `pages` of other promises.
  def highest(b: int, who: Set[int], pages: Set[Page]): int -> Vote = {
    val told = who.map(a => promises.get(b).get(a).votes).flatten().union(
      pages.map(page => promises.get(b).get(page.a).votes.filter(r => r.slot < page.upto)).flatten())
    told.map(r => r.slot).mapBy(s =>
      told.filter(r => r.slot == s).fold({ bal: 0, cmd: NOOP }, (top, r) =>
        if (r.bal > top.bal) { bal: r.bal, cmd: r.cmd } else top))
  }

  /// The ballot `b` ends its Phase 1 on the promises of `who`, a Phase-1 quorum
  /// of each group that it asked, less the groups that it does not need. Its owner
  /// promised no higher ballot: that one may count on it (`unused`). `pages`
  /// are the acceptors that it heard in part, each up to a slot: they are in no
  /// quorum, and their votes count. The new commands start at `front`, above
  /// every slot that it heard a vote for.
  action Win(b: int, who: Set[int], pages: Set[Page], front: int): bool = all {
    ballots.keys().contains(b),
    ballots.get(b).stage == "asks",
    prom.get(ballots.get(b).owner) <= b,
    who.subseteq(promises.get(b).keys()),
    who.forall(a => promises.get(b).get(a).next == END),
    ballots.get(b).prior.forall(g => phase1(g, who) or unused(b, g, promises.get(b).keys())),
    pages.forall(page => promises.get(b).keys().contains(page.a) and
      (promises.get(b).get(page.a).next == END or page.upto <= promises.get(b).get(page.a).next)),
    val heard = highest(b, who, pages)
    all {
      front == max(heard.keys().map(s => s + 1), ballots.get(b).first),
      ballots' = ballots.setBy(b, old =>
        { ...old, stage: "leads", front: front, next: front, heard: heard, won: true, covered: true }),
    },
    promises' = promises, rounds' = rounds,
    chosen' = chosen, keepAcceptors, keepLearners, keepMatchmakers,
  }

  /// The ballot `b` proposes `cmd` at the slot `s`, one time. Below its front,
  /// that is the value to recover, or a no-op when there is none and its Phase 1
  /// asked for the slot. From its front on, it is any command, in the next slot.
  /// It proposes nothing below the floor of its owner: an acceptor with that floor
  /// said nothing of the votes there, so the highest one that it heard can be old.
  action Propose(b: int, s: int, cmd: int): bool = all {
    ballots.keys().contains(b),
    not(rounds.keys().contains((b, s))),
    val ballot = ballots.get(b)
    all {
      ballot.stage == "leads",
      floors.get(ballot.owner) <= s,
      if (s >= ballot.front) s == ballot.next
      else if (ballot.heard.keys().contains(s)) cmd == ballot.heard.get(s).cmd
      else s >= ballot.first and cmd == NOOP,
      ballots' = if (s >= ballot.front) ballots.set(b, { ...ballot, next: s + 1 }) else ballots,
    },
    rounds' = rounds.put((b, s), { cmd: cmd, by: Set() }),
    promises' = promises, chosen' = chosen, keepAcceptors, keepLearners, keepMatchmakers,
  }

  /// The acceptor `a` votes for the value `cmd` that the ballot `b` proposed at
  /// the slot `s`. It is in the group of the ballot, or it leads the ballot.
  action Accept(a: int, b: int, s: int, cmd: int): bool = all {
    rounds.keys().contains((b, s)),
    ballots.get(b).group.members.contains(a) or a == ballots.get(b).owner,
    prom.get(a) <= b,
    floors.get(a) <= s,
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
    floors' = floors, ballots' = ballots, promises' = promises, keepLearners, keepMatchmakers,
  }

  /// The node `n` learns that `cmd` is chosen at the slot `s`.
  action Learn(n: int, s: int, cmd: int): bool = all {
    chosen.contains({ slot: s, cmd: cmd }),
    not(gone.contains(n)),
    learned' = learned.setBy(n, mine => mine.put(s, cmd)),
    reported' = reported, losses' = losses, gone' = gone,
    ballots' = ballots, promises' = promises, rounds' = rounds,
    chosen' = chosen, keepAcceptors, keepMatchmakers,
  }

  /// The node `n` takes the state of a node that holds every slot below `upto`.
  action Jump(n: int, upto: int): bool = all {
    not(gone.contains(n)),
    learned.keys().exists(m => 0.to(upto - 1).forall(s => learned.get(m).keys().contains(s))),
    learned' = learned.setBy(n, mine => mine.keys().union(0.to(upto - 1)).mapBy(s =>
      chosen.filter(c => c.slot == s).fold(NOOP, (_, c) => c.cmd))),
    reported' = reported, losses' = losses, gone' = gone, ballots' = ballots, promises' = promises, rounds' = rounds,
    chosen' = chosen, keepAcceptors, keepMatchmakers,
  }

  /// The node `n` says that it holds every slot below `upto`, for good.
  action Hold(n: int, upto: int): bool = all {
    not(gone.contains(n)),
    reported.get(n) <= upto,
    0.to(upto - 1).forall(s => learned.get(n).keys().contains(s)),
    reported' = reported.set(n, upto),
    losses' = losses,
    learned' = learned, gone' = gone, ballots' = ballots, promises' = promises, rounds' = rounds,
    chosen' = chosen, keepAcceptors, keepMatchmakers,
  }

  /// A store that the learner `n` lost said to the ballot `b` that it held every slot
  /// below `slot`.
  def lostTo(b: int, n: int, slot: int): bool =
    losses.exists(l => l.node == n and l.bal == b and l.upto >= slot)

  /// Enough learners of the ballot `b` said that they hold every slot below `slot`.
  def heldBy(b: int, slot: int): bool = {
    val g = ballots.get(b).group
    g.learners.filter(n => reported.get(n) >= slot or lostTo(b, n, slot)).size() >= g.keep
  }

  /// Each slot below `slot` is chosen at the ballot `b` or below it.
  def chosenBy(b: int, slot: int): bool =
    0.to(slot - 1).forall(s => rounds.keys().exists(r =>
      r._2 == s and r._1 <= b and phase2(ballots.get(r._1).group, rounds.get(r).by)))

  /// The acceptor `a` votes in no slot below `floor` any more, and reports none.
  /// The code drops the votes there: enough learners of the group of one leader
  /// hold those slots, or another acceptor told it so. With matchmakers, the slots
  /// are chosen at the ballot of that leader or below. A later ballot may have
  /// another group, and the learners of the old one can shut down.
  action Raise(a: int, floor: int): bool = all {
    not(gone.contains(a)),
    floors.get(a) < floor,
    or {
      ballots.keys().exists(b => and {
        ballots.get(b).won,
        heldBy(b, floor),
        alone or chosenBy(b, floor),
      }),
      floors.keys().exists(o => floors.get(o) >= floor),
    },
    floors' = floors.set(a, floor),
    votes' = votes,
    ballots' = ballots.keys().mapBy(b => {
      val mine = ballots.get(b)
      if (mine.owner != a) mine
      else if (mine.stage == "leads" and mine.next < floor) { ...mine, next: floor }
      else if (mine.stage == "asks" and mine.first < floor) { ...mine, first: floor }
      else mine
    }),
    prom' = prom, promises' = promises, rounds' = rounds, chosen' = chosen, keepLearners,
    keepMatchmakers,
  }

  /// The leader of the ballot `b` asks the matchmakers to forget each ballot below
  /// it. A later Phase 1 then asks its group and no older one. So a Phase-2 quorum
  /// of its group must refuse the slots below its front, where an older group may
  /// have chosen a value, and enough of its own learners must hold them.
  action Collect(b: int): bool = all {
    not(alone),
    ballots.keys().contains(b),
    val mine = ballots.get(b)
    all {
      mine.stage == "leads",
      mine.covered,
      phase2(mine.group, floors.keys().filter(a => floors.get(a) >= mine.front)),
      heldBy(b, mine.front),
    },
    not(collects.contains(b)),
    collects' = collects.union(Set(b)),
    fixed' = fixed, sets' = sets, stopped' = stopped, registry' = registry, forgot' = forgot,
    answers' = answers, ballots' = ballots, promises' = promises, rounds' = rounds,
    chosen' = chosen, keepAcceptors, keepLearners,
  }

  /// The matchmaker `m` forgets each ballot below `b`. The model keeps them, and
  /// `matched` does not count them.
  action Forget(m: int, b: int): bool = all {
    collects.contains(b),
    serves(m),
    forgot' = forgot.setBy(seatOf(m), floor => max(Set(b), floor)),
    registry' = registry,
    collects' = collects,
    fixed' = fixed, sets' = sets, stopped' = stopped, answers' = answers,
    ballots' = ballots, promises' = promises, rounds' = rounds,
    chosen' = chosen, keepAcceptors, keepLearners,
  }

  /// The node `n` shuts down for good: a majority of the last matchmakers forgot the
  /// ballots below some ballot, and none of them holds one from it on that names
  /// the node.
  action Retire(n: int): bool = all {
    not(gone.contains(n)),
    val last = max(sets.keys(), 0)
    collects.exists(b => and {
      most(last, registry.keys().filter(seat => seat._1 == last and forgot.get(seat) >= b)
        .map(seat => seat._2)),
      registry.keys().forall(seat => registry.get(seat).forall(x =>
        x < b or not(ballots.get(x).group.members.contains(n)))),
    }),
    gone' = gone.union(Set(n)),
    learned' = learned, reported' = reported, losses' = losses, ballots' = ended(n), promises' = promises,
    rounds' = rounds, chosen' = chosen, keepAcceptors, keepMatchmakers,
  }

  /// The leader `n` stops leading.
  action StepDown(n: int): bool = all {
    ballots.keys().exists(b => ballots.get(b).owner == n and ballots.get(b).stage == "leads"),
    ballots' = ended(n),
    promises' = promises, rounds' = rounds,
    chosen' = chosen, keepAcceptors, keepLearners, keepMatchmakers,
  }

  /// The node `n` crashes and starts again. Its ballots end, and it no longer
  /// knows the slots `lost`. It knows every slot below `upto`, and what it said
  /// that it holds.
  action Restart(n: int, upto: int, lost: Set[int]): bool = all {
    val mine = learned.get(n)
    all {
      0.to(upto - 1).forall(s => mine.keys().contains(s)),
      lost.forall(s => s >= upto and s >= reported.get(n) and mine.keys().contains(s)),
      learned' = learned.set(n, mine.keys().exclude(lost).mapBy(s => mine.get(s))),
    },
    not(gone.contains(n)),
    reported' = reported, losses' = losses, gone' = gone, ballots' = ended(n),
    promises' = promises, rounds' = rounds, chosen' = chosen, keepAcceptors, keepMatchmakers,
  }

  /// The learners of the ballot `b` that miss what they said to it, once `n` loses its
  /// store.
  def missing(b: int, n: int): Set[int] =
    ballots.get(b).group.learners.filter(o =>
      o == n or lostTo(b, o, reported.get(o) + 1))

  /// The learner `n` loses its store, and starts again with an empty one: its
  /// place moved, or its disk is gone. It never promised: an acceptor that loses
  /// its store forgets what it promised. And no ballot that led has `keep` learners
  /// that miss what they said to it, so one that it counts still holds it.
  action Lose(n: int): bool = all {
    prom.get(n) == 0,
    ballots.keys().filter(b => ballots.get(b).won).forall(b =>
      missing(b, n).size() < ballots.get(b).group.keep),
    losses' = losses.union(ballots.keys().filter(b => ballots.get(b).won).map(b =>
      { node: n, bal: b, upto: reported.get(n) })),
    learned' = learned.set(n, Map()),
    reported' = reported.set(n, 0),
    gone' = gone, ballots' = ballots, promises' = promises, rounds' = rounds,
    chosen' = chosen, keepAcceptors, keepMatchmakers,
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
  /// The sets that a handover of the matchmakers may choose, and the last
  /// generation.
  pure val NEXT: Set[Set[int]] = Set()
  pure val LAST = 1
  pure def group(names: Set[int]): Group =
    { members: names, rows: Set(), cols: Set(), learners: names, keep: (names.size() + 1) / 2 }
  pure val FIRST = group(NODES)
  pure val GROUPS = Set(FIRST)

  action init = start(NODES, FIRST, MATCHMAKERS)

  /// The command that the ballot `b` recovers at the slot `s`. Its new commands
  /// have its own number, so two ballots never propose the same one.
  def heardAt(b: int, s: int): Set[int] = {
    val heard = ballots.get(b).heard
    heard.keys().filter(t => t == s).map(t => heard.get(t).cmd)
  }

  /// The sets of groups that the ballot `b` may ask.
  def heardOf(b: int): Set[Set[Group]] =
    if (answers.keys().contains(b))
      answers.get(b).keys().map(seat => answers.get(b).get(seat).held).flatten()
        .map(x => ballots.get(x).group).powerset()
    else Set(Set(FIRST))

  /// Whether `step` has the learners, the floors, and what follows them: a leader
  /// that asks the matchmakers to forget, and a node that shuts down.
  pure val COLLECTS = false

  /// One step of anybody, for the checkers. A step that changes nothing is not a
  /// step here, and a crash loses no learned slot.
  action step = any {
    {
      nondet b = OWNERS.keys().oneOf()
      nondet g = GROUPS.oneOf()
      Select(OWNERS.get(b), b, g)
    },
    all {
      not(alone),
      nondet b = OWNERS.keys().oneOf()
      nondet seat = registry.keys().oneOf()
      Register(seat._2, b)
    },
    {
      nondet b = OWNERS.keys().oneOf()
      nondet prior = heardOf(b).oneOf()
      Prepare(OWNERS.get(b), b, floors.get(OWNERS.get(b)), prior)
    },
    all {
      not(alone),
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
      Promise(a, b, ballots.get(b).first, END, reports(a, ballots.get(b).first, END))
    },
    all {
      ballots.keys() != Set(),
      nondet b = ballots.keys().oneOf()
      nondet who = (if (promises.keys().contains(b)) promises.get(b).keys() else Set()).powerset().oneOf()
      nondet front = STARTS.oneOf()
      Win(b, who, Set(), front)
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
    all {
      not(alone),
      ballots.keys() != Set(),
      nondet b = ballots.keys().oneOf()
      Cover(b)
    },
    all {
      COLLECTS,
      chosen != Set(),
      nondet n = prom.keys().oneOf()
      nondet c = chosen.oneOf()
      all { not(learned.get(n).keys().contains(c.slot)), Learn(n, c.slot, c.cmd) }
    },
    all {
      COLLECTS,
      nondet n = prom.keys().oneOf()
      nondet upto = STARTS.oneOf()
      all { reported.get(n) < upto, Hold(n, upto) }
    },
    all {
      COLLECTS,
      nondet n = prom.keys().oneOf()
      all { learned.get(n) != Map(), Lose(n) }
    },
    all {
      COLLECTS,
      nondet a = prom.keys().oneOf()
      nondet floor = STARTS.oneOf()
      Raise(a, floor)
    },
    all {
      COLLECTS,
      ballots.keys() != Set(),
      nondet b = ballots.keys().oneOf()
      Collect(b)
    },
    all {
      collects != Set(),
      nondet b = collects.oneOf()
      nondet seat = registry.keys().oneOf()
      all { forgot.get(seatOf(seat._2)) < b, Forget(seat._2, b) }
    },
    all {
      NEXT != Set(),
      nondet seat = registry.keys().oneOf()
      Stop(seat._2, seat._1)
    },
    all {
      NEXT != Set(),
      nondet members = NEXT.oneOf()
      nondet m = members.oneOf()
      nondet gen = sets.keys().map(g => g + 1).oneOf()
      nondet from = stopped.powerset().oneOf()
      val floor = max(from.map(seat => forgot.get(seat)), ownFloor(m))
      val held = from.map(seat => registry.get(seat)).flatten().filter(b => b >= floor)
      all { gen <= LAST, Serve(m, gen, members, floor, held) }
    },
    all {
      COLLECTS,
      nondet n = prom.keys().oneOf()
      Retire(n)
    },
  }

  /// One value is chosen in each slot.
  val agreement = chosen.map(c => c.slot).size() == chosen.size()
  /// A node knows only chosen values.
  val learnedChosen = learned.keys().forall(n => learned.get(n).keys().forall(s =>
    chosen.contains({ slot: s, cmd: learned.get(n).get(s) })))
  /// Each slot below a floor is held by a node that did not shut down.
  val kept = floors.keys().forall(a => 0.to(floors.get(a) - 1).forall(s =>
    learned.keys().exclude(gone).exists(n => learned.get(n).keys().contains(s))))
  val safe = agreement and learnedChosen and kept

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
  /// A ballot leads with an answer of a later set of matchmakers.
  val handed = answers.keys().exists(b =>
    ballots.get(b).won and answers.get(b).keys().exists(seat => seat._1 > 0))

  /// The controls of the reachability claims: `quint run --invariant neverFilled`
  /// must find a run that breaks it.
  val neverRecovered = not(recovered)
  val neverFilled = not(filled)
  val neverAhead = not(ahead)
  val neverCarried = not(carried)
  val neverCrossed = not(crossed)
}

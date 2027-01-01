// -*- mode: Bluespec; -*-
/// The handover of the set of matchmakers (Matchmaker Paxos §5), again and
/// again. These are the rules that `matchmaker/generation.rs` and
/// `matchmaker/reconfigurer.rs` must keep.
///
/// The set in force is a generation. To replace it, its members stop, and a
/// majority of them gives what they hold: the highest floor, and each ballot
/// registered at it or above. The members of the next set boot with that. The
/// members of the old set then choose the next one in a decree, and its members
/// serve. A set may be proposed and not chosen, and a matchmaker may skip a
/// generation.
///
/// Where it is not the paper, on purpose:
/// - The decree is Paxos, and `Decree.qnt` has its rules. Here a vote is any vote
///   that keeps one set at each ballot of the decree, and one set chosen. So a
///   vote that Paxos makes is a step here, and a second chosen set is none.
/// - A vote needs a majority of the proposed set that booted, and the paper waits
///   for each member.
/// - A member may also boot from another one of the same set. The state is the same
///   as the one that a majority gave, so it is no other step here.
/// - A member of both sets keeps its own floor when it is the higher one. A leader
///   asked for that floor, so no ballot below it counts.
///
/// `Log.qnt` has what the matchmakers are for. It takes a new set as given, with
/// what `carried` and `closed` promise here.
///
///     quint run Handover.qnt --invariant safe
module Handover {
  /// What a matchmaker holds: its floor, and the ballots that it registered.
  type State = { floor: int, held: Set[int] }
  /// What the matchmaker `m` held when it stopped in the generation `gen`.
  type Stopped = { m: int, gen: int, state: State }
  /// The matchmaker `m`, of the set `members` proposed for the generation `gen`,
  /// booted.
  type Booted = { m: int, gen: int, members: Set[int], state: State }
  /// The matchmaker `m` of the generation `gen` voted for the next set.
  type Voted = { m: int, gen: int, bal: int, members: Set[int] }

  pure val EMPTY: State = { floor: 0, held: Set() }

  /// generation: its set, once the decree of the one before chose it
  var sets: int -> Set[int]
  /// matchmaker: the generation that it is in
  var gens: int -> int
  /// the matchmakers that serve
  var serving: Set[int]
  /// matchmaker: what it holds
  var states: int -> State
  var stopped: Set[Stopped]
  var boots: Set[Booted]
  var votes: Set[Voted]
  /// every answer of a matchmaker, for the invariants: in its generation, it
  /// registered a ballot, or raised its floor to one
  var registered: Set[{ m: int, gen: int, bal: int }]
  var raised: Set[{ m: int, gen: int, bal: int }]

  pure def max(s: Set[int], least: int): int = s.fold(least, (m, x) => if (x > m) x else m)
  pure def majority(members: Set[int], who: Set[int]): bool =
    2 * who.size() > members.size()

  /// What a majority that stopped gives to the next set.
  pure def close(from: Set[State]): State = {
    val floor = max(from.map(s => s.floor), 0)
    { floor: floor, held: from.map(s => s.held).flatten().filter(b => b >= floor) }
  }

  /// The initial state: the matchmakers `first` serve, and `names` are all.
  action start(names: Set[int], first: Set[int]): bool = all {
    sets' = Map(0 -> first),
    gens' = names.mapBy(_ => 0),
    serving' = first,
    states' = names.mapBy(_ => EMPTY),
    stopped' = Set(),
    boots' = Set(),
    votes' = Set(),
    registered' = Set(),
    raised' = Set(),
  }

  /// The matchmaker `m` registers the ballot `b`.
  action Register(m: int, b: int): bool = all {
    serving.contains(m),
    states.get(m).floor <= b,
    states.get(m).held.forall(held => held < b),
    states' = states.setBy(m, s => { ...s, held: s.held.union(Set(b)) }),
    registered' = registered.union(Set({ m: m, gen: gens.get(m), bal: b })),
    sets' = sets, gens' = gens, serving' = serving, stopped' = stopped, boots' = boots,
    votes' = votes, raised' = raised,
  }

  /// The matchmaker `m` forgets each ballot below `b`. The model keeps them, and
  /// `close` leaves them out.
  action Forget(m: int, b: int): bool = all {
    serving.contains(m),
    states' = states.setBy(m, s => { ...s, floor: max(Set(b), s.floor) }),
    raised' = raised.union(Set({ m: m, gen: gens.get(m), bal: b })),
    sets' = sets, gens' = gens, serving' = serving, stopped' = stopped, boots' = boots,
    votes' = votes, registered' = registered,
  }

  /// The matchmaker `m` of the generation `gen` serves no more, and what it holds
  /// never changes again there.
  action Stop(m: int, gen: int): bool = all {
    serving.contains(m),
    gens.get(m) == gen,
    serving' = serving.exclude(Set(m)),
    stopped' = stopped.union(Set({ m: m, gen: gen, state: states.get(m) })),
    sets' = sets, gens' = gens, states' = states, boots' = boots, votes' = votes,
    registered' = registered, raised' = raised,
  }

  /// `m`, of the set `members` proposed for the generation `gen`, boots with the
  /// state that a majority of the generation before gives.
  action Boot(m: int, gen: int, members: Set[int], floor: int, held: Set[int]): bool = all {
    members.contains(m),
    val state = { floor: floor, held: held }
    all {
      sets.keys().contains(gen - 1),
      stopped.filter(s => s.gen == gen - 1).powerset().exists(from => and {
        majority(sets.get(gen - 1), from.map(s => s.m)),
        state == close(from.map(s => s.state)),
      }),
      boots' = boots.union(Set({ m: m, gen: gen, members: members, state: state })),
    },
    sets' = sets, gens' = gens, serving' = serving, states' = states, stopped' = stopped,
    votes' = votes, registered' = registered, raised' = raised,
  }

  /// The votes `cast` choose the next set at the ballot `b` of the generation `gen`.
  def choosesAt(cast: Set[Voted], gen: int, b: int): bool =
    majority(sets.get(gen), cast.filter(v => v.gen == gen and v.bal == b).map(v => v.m))

  /// The matchmaker `m` of the generation `gen` votes at the ballot `b` of the
  /// decree that `members` are the next one. It votes at no ballot below its last one.
  /// A ballot proposes the set of the highest vote that some majority of the members
  /// has below it, or any set when they have none (P2c of Paxos Made Simple). So a vote
  /// at a ballot below the choice can still come, for another set, and it chooses
  /// nothing.
  action Vote(m: int, gen: int, b: int, members: Set[int]): bool = all {
    gens.get(m) == gen,
    sets.get(gen).contains(m),
    majority(members, boots.filter(boot => boot.gen == gen + 1 and boot.members == members).map(boot => boot.m)),
    votes.forall(v => v.gen == gen and v.bal == b implies v.members == members),
    votes.forall(v => v.gen == gen and v.m == m implies v.bal <= b),
    sets.get(gen).powerset().exists(who => {
      val seen = votes.filter(v => v.gen == gen and v.bal < b and who.contains(v.m))
      majority(sets.get(gen), who) and seen.forall(v =>
        v.members == members or seen.exists(w => v.bal < w.bal))
    }),
    val now = votes.union(Set({ m: m, gen: gen, bal: b, members: members }))
    all {
      choosesAt(now, gen, b) and sets.keys().contains(gen + 1) implies sets.get(gen + 1) == members,
      votes' = now,
      sets' = if (choosesAt(now, gen, b)) sets.put(gen + 1, members) else sets,
    },
    gens' = gens, serving' = serving, states' = states, stopped' = stopped, boots' = boots,
    registered' = registered, raised' = raised,
  }

  /// The matchmaker `m` serves in the generation `gen`, whose chosen set is
  /// `members`, with the state that it booted with. When its own floor is higher,
  /// it keeps that one.
  action Serve(m: int, gen: int, members: Set[int], floor: int, held: Set[int]): bool = all {
    gens.get(m) < gen,
    sets.keys().contains(gen),
    sets.get(gen) == members,
    boots.exists(boot => and {
      boot.m == m,
      boot.gen == gen,
      boot.members == members,
      floor == max(Set(states.get(m).floor), boot.state.floor),
      held == boot.state.held.filter(b => b >= floor),
    }),
    gens' = gens.set(m, gen),
    serving' = serving.union(Set(m)),
    states' = states.set(m, { floor: floor, held: held }),
    sets' = sets, stopped' = stopped, boots' = boots, votes' = votes,
    registered' = registered, raised' = raised,
  }

  /// The bounds of `init` and of `step`.
  pure val NAMES = 1.to(3)
  pure val FIRST = Set(1, 2)
  pure val TARGETS = Set(FIRST, Set(3))
  pure val BALLOTS = 1.to(2)
  pure val VOTES = 1.to(1)
  pure val LAST = 2

  action init = start(NAMES, FIRST)

  /// One step of anybody, for the checkers.
  action step = any {
    {
      nondet m = NAMES.oneOf()
      nondet b = BALLOTS.oneOf()
      Register(m, b)
    },
    {
      nondet m = NAMES.oneOf()
      nondet b = BALLOTS.oneOf()
      Forget(m, b)
    },
    {
      nondet m = NAMES.oneOf()
      Stop(m, gens.get(m))
    },
    {
      nondet gen = 1.to(LAST).oneOf()
      nondet members = TARGETS.oneOf()
      nondet m = NAMES.oneOf()
      nondet from = stopped.powerset().oneOf()
      val state = close(from.map(s => s.state))
      Boot(m, gen, members, state.floor, state.held)
    },
    {
      nondet m = NAMES.oneOf()
      nondet b = VOTES.oneOf()
      nondet members = TARGETS.oneOf()
      all { gens.get(m) < LAST, Vote(m, gens.get(m), b, members) }
    },
    all {
      boots != Set(),
      nondet boot = boots.oneOf()
      val floor = max(Set(states.get(boot.m).floor), boot.state.floor)
      Serve(boot.m, boot.gen, boot.members, floor, boot.state.held.filter(b => b >= floor))
    },
  }

  /// The matchmakers that did `what` with a ballot that `which` allows, in the
  /// generation `gen`, are a majority of it.
  def did(what: Set[{ m: int, gen: int, bal: int }], gen: int, which: int => bool): bool =
    majority(sets.get(gen), what.filter(x => x.gen == gen and which(x.bal)).map(x => x.m))
  /// What the states of a later generation carry of the ones before: each floor
  /// that a majority raised, and each ballot from the floor on that a majority
  /// registered.
  val carried = serving.forall(m => sets.keys().filter(g => g < gens.get(m)).forall(g => {
    val mine = states.get(m)
    raised.map(x => x.bal).forall(b => did(raised, g, x => x >= b) implies b <= mine.floor)
      and registered.map(x => x.bal).forall(b =>
        did(registered, g, x => x == b) implies (b < mine.floor or mine.held.contains(b)))
  }))
  /// A matchmaker of a later generation holds what some majority of the one before
  /// held when it stopped. So no majority there takes a request any more. This is
  /// what `Log.qnt` takes.
  val closed = serving.forall(m => gens.get(m) == 0 or {
    val mine = states.get(m)
    val before = gens.get(m) - 1
    stopped.filter(s => s.gen == before).powerset().exists(from => and {
      majority(sets.get(before), from.map(s => s.m)),
      close(from.map(s => s.state)).floor <= mine.floor,
      close(from.map(s => s.state)).held.filter(b => b >= mine.floor).subseteq(mine.held),
    })
  })
  /// A matchmaker serves only in the one set that the decree chose.
  val placed = serving.forall(m => sets.get(gens.get(m)).contains(m))
  val safe = carried and closed and placed

  /// The states that some walk must reach: a later set serves, a matchmaker
  /// skipped a generation, and two sets were proposed for one generation.
  val replaced = serving.exists(m => gens.get(m) > 0)
  val skipped = serving.exists(m => gens.get(m) > 1
    and not(stopped.exists(s => s.m == m and s.gen == gens.get(m) - 1)))
  val contested = boots.exists(x => boots.exists(y => x.gen == y.gen and x.members != y.members))

  val neverReplaced = not(replaced)
  val neverSkipped = not(skipped)
  val neverContested = not(contested)
}

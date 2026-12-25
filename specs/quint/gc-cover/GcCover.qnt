// -*- mode: Bluespec; -*-
/// The cover of a GC floor across a move, the fault of #1962 (GC retires an
/// old configuration while its nodes hold the only copies of the chosen
/// prefix).
///
/// A node is an acceptor and a learner. The old configuration chooses some
/// slots, then the journal moves onto fresh nodes. The leader of the new
/// configuration asks the matchmakers to forget the old one (GC). Once the
/// GC floor is effective, the old nodes may retire.
///
/// An acceptor floor says "`f + 1` learners hold every slot below me", for
/// the learners of the configuration whose leader computed it. A node takes
/// that floor from any beat of the pool, also when it holds no slot.
///
/// `RULE` selects when the leader may ask for GC:
/// - "learned": a Phase-2 quorum of the new configuration reports an
///   acceptor floor at the fence, and `f + 1` of its own learners hold every
///   slot below the fence.
/// - "floors": the acceptor floors alone. This is the control: it is the
///   rule that #1962 found on `main`.
module GcCover {
  const RULE: str
  /// The slots that the old configuration can choose.
  const SLOTS: int

  pure val OLD = Set("n1", "n2", "n3")
  pure val NEW = Set("n4", "n5", "n6")
  pure val POOL = OLD.union(NEW)
  /// `f + 1` of three nodes: a majority.
  pure def quorum(q: Set[str], c: Set[str]): bool = 2 * q.intersect(c).size() > c.size()

  /// the slots `1..chosen` are chosen
  var chosen: int
  /// node: it holds the slots `1..held`
  var held: str -> int
  /// node: its acceptor floor
  var floor: str -> int
  /// the new configuration is in force
  var moved: bool
  /// the chosen prefix when the new leader was elected
  var fence: int
  /// the matchmakers forgot the old configuration
  var gcEffective: bool
  var retired: Set[str]

  action init = all {
    chosen' = 0,
    held' = POOL.mapBy(_ => 0),
    floor' = POOL.mapBy(_ => 0),
    moved' = false,
    fence' = 0,
    gcEffective' = false,
    retired' = Set(),
  }

  /// The floor point of the old configuration: the highest slot that
  /// `f + 1` of its learners hold.
  def floorPoint: int =
    0.to(SLOTS).filter(p => quorum(OLD.filter(n => held.get(n) >= p), OLD)).fold(0, (m, p) => if (p > m) p else m)

  /// The old configuration chooses the next slot, and the learners of a
  /// Phase-2 quorum learn it.
  action choose = {
    nondet q = OLD.powerset().filter(s => quorum(s, OLD)).oneOf()
    all {
      not(moved),
      chosen < SLOTS,
      chosen' = chosen + 1,
      held' = held.keys().mapBy(n => if (q.contains(n) and held.get(n) == chosen) chosen + 1 else held.get(n)),
      floor' = floor, moved' = moved, fence' = fence, gcEffective' = gcEffective, retired' = retired,
    }
  }

  /// A node learns its next slot from a node that holds it (catch-up).
  action learn = {
    nondet n = POOL.oneOf()
    all {
      not(retired.contains(n)),
      POOL.exclude(retired).exists(m => held.get(m) > held.get(n)),
      held' = held.set(n, held.get(n) + 1),
      chosen' = chosen, floor' = floor, moved' = moved, fence' = fence,
      gcEffective' = gcEffective, retired' = retired,
    }
  }

  /// A node hears a beat of the old configuration and takes its floor point.
  action hearFloor = {
    nondet n = POOL.oneOf()
    all {
      not(retired.contains(n)),
      OLD.exclude(retired) != Set(),
      floor' = floor.set(n, if (floorPoint > floor.get(n)) floorPoint else floor.get(n)),
      chosen' = chosen, held' = held, moved' = moved, fence' = fence,
      gcEffective' = gcEffective, retired' = retired,
    }
  }

  /// The journal moves onto the new configuration, and its leader is elected.
  action move = all {
    not(moved),
    moved' = true,
    fence' = chosen,
    chosen' = chosen, held' = held, floor' = floor, gcEffective' = gcEffective, retired' = retired,
  }

  /// The leader of the new configuration asks for GC, and the floor becomes
  /// effective.
  action gc = all {
    moved,
    not(gcEffective),
    quorum(NEW.filter(n => floor.get(n) >= fence), NEW),
    RULE == "learned" implies quorum(NEW.filter(n => held.get(n) >= fence), NEW),
    gcEffective' = true,
    chosen' = chosen, held' = held, floor' = floor, moved' = moved, fence' = fence, retired' = retired,
  }

  /// A node of the old configuration retires.
  action retire = {
    nondet n = OLD.oneOf()
    all {
      gcEffective,
      retired' = retired.union(Set(n)),
      chosen' = chosen, held' = held, floor' = floor, moved' = moved, fence' = fence,
      gcEffective' = gcEffective,
    }
  }

  action step = any { choose, learn, hearFloor, move, gc, retire }

  /// Once the old configuration is forgotten, `f + 1` learners of the new
  /// one hold each chosen slot.
  val covered = gcEffective implies
    1.to(chosen).forall(p => quorum(NEW.filter(n => held.get(n) >= p), NEW))

  /// No chosen slot is lost: a node that did not retire holds it.
  val noLoss = 1.to(chosen).forall(p => POOL.exclude(retired).exists(n => held.get(n) >= p))

  val safe = covered and noLoss

  /// Reachability: the old nodes all retired and the new ones hold the prefix.
  val movedAway = chosen == SLOTS and OLD.subseteq(retired) and NEW.forall(n => held.get(n) == chosen)
}

module learned {
  import GcCover(RULE = "learned", SLOTS = 2).*
}

module floors {
  import GcCover(RULE = "floors", SLOTS = 2).*
}

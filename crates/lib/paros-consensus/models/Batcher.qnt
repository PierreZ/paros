// -*- mode: Bluespec; -*-
/// The batcher (§4.1) and the unbatcher (§4.2) of Compartmentalized Paxos: the rules
/// that `paros_consensus::batcher::{Batcher, Unbatcher}` must keep, with the
/// clients on one side and the replicas on the other.
///
/// The model has no Paxos: a batch that a leader takes lands whole at its
/// journal, and each replica of the log would run it in the same way. A replica
/// runs each write of a batch alone, in order.
///
/// The log side (`Land`, `ranOnce`, `answersAreTrue`) is there to judge the
/// batcher: does a write keep its client and its count, so that a table can run
/// it once? In the walk, the log and its client table are a party of the test.
/// The table of the code is in `journal/state.rs`, and this model does not
/// judge it.
///
/// Where it is not the paper, on purpose:
/// - A batcher has one lane for each journal, and a batch is of one journal.
/// - A batch has limits. A write over the limits by itself goes alone.
/// - A client sends a write again, so a write may land twice. A client table at
///   the replica runs it once: a write that its client already ran runs nothing.
/// - A node that does not lead refuses a batch, and the batcher holds it until
///   it learns of another leader (frankenpaxos `Batcher`).
///
/// The rule that says when a full lane leaves is not here: a lane may leave at
/// any time, and only whole. Every message ever sent stays in its set, so a
/// message that is lost, late or repeated needs no step here.
///
/// A walk of the code gives each of its steps to this model
/// (`crates/sim/consensus-sim/src/batcher.rs`), so each action takes every
/// choice as a parameter. `step` picks them for the simulator and the model
/// checkers of Quint:
///
///     quint run Batcher.qnt --invariant safe
module Batcher {
  /// A write of a client: its writer, the count `k` of the writer, its journal,
  /// its records and their bytes.
  type Made = { writer: int, k: int, jr: int, n: int, bytes: int }
  type Batch = { jr: int, ws: List[int] }
  /// The write `tok` has the `n` records from the position `seq` of its journal.
  type Range = { tok: int, seq: int, n: int }

  /// the limits of a batch
  var maxRecords: int
  var maxBytes: int
  /// each write that a client made, by its name
  var writes: int -> Made
  /// client: the write that it waits for, 0 for none
  var waits: int -> int
  /// batcher: the writes of the lane of each journal, in the order they came
  var lanes: int -> List[int]
  /// batcher: the batches that a node refused, in the order they came back
  var held: List[Batch]
  /// batcher: the node that it thinks leads
  var guess: int
  /// every batch that left the batcher
  var batches: Set[Batch]
  /// the node that leads, and every node that ever led
  var leader: int
  var led: Set[int]
  /// journal: how many records it has
  var ends: int -> int
  /// each write that ran, and the position of its first record
  var ran: int -> int
  /// the results of each batch that landed, for an unbatcher
  var results: Set[List[Range]]
  /// each answer that an unbatcher sent
  var answers: Set[Range]

  def records(ws: List[int]): int = ws.foldl(0, (sum, t) => sum + writes.get(t).n)
  def bytes(ws: List[int]): int = ws.foldl(0, (sum, t) => sum + writes.get(t).bytes)
  def fits(ws: List[int]): bool = records(ws) <= maxRecords and bytes(ws) <= maxBytes

  /// The initial state: no write, and node 0 leads.
  action start(clients: Set[int], journals: Set[int], max_records: int, max_bytes: int): bool = all {
    maxRecords' = max_records,
    maxBytes' = max_bytes,
    writes' = Map(),
    waits' = clients.mapBy(_ => 0),
    lanes' = journals.mapBy(_ => List()),
    held' = List(),
    guess' = 0,
    batches' = Set(),
    leader' = 0,
    led' = Set(0),
    ends' = journals.mapBy(_ => 0),
    ran' = Map(),
    results' = Set(),
    answers' = Set(),
  }
  action init = start(Set(1, 2), Set(0, 1), 3, 3)

  action keepLimits = all { maxRecords' = maxRecords, maxBytes' = maxBytes }
  action keepClients = all { writes' = writes, waits' = waits }
  action keepBatcher = all { lanes' = lanes, held' = held, guess' = guess }
  action keepLog = all { leader' = leader, led' = led, ends' = ends, ran' = ran }

  /// The client `w` makes its write `t`, with the count `k`, for the journal
  /// `j`. It waits for one write at a time, and its counts grow.
  action Write(w: int, t: int, k: int, j: int, n: int, b: int): bool = all {
    waits.get(w) == 0,
    t > 0,
    not(writes.keys().contains(t)),
    writes.keys().forall(u => writes.get(u).writer == w implies writes.get(u).k < k),
    writes' = writes.put(t, { writer: w, k: k, jr: j, n: n, bytes: b }),
    waits' = waits.set(w, t),
    batches' = batches, results' = results, answers' = answers,
    keepLimits, keepBatcher, keepLog,
  }

  /// The write `t` joins the lane of its journal, which stays within the
  /// limits.
  action Push(t: int): bool = all {
    writes.keys().contains(t),
    val j = writes.get(t).jr
    val lane = lanes.get(j).append(t)
    all {
      fits(lane),
      lanes' = lanes.set(j, lane),
    },
    held' = held, guess' = guess,
    batches' = batches, results' = results, answers' = answers,
    keepLimits, keepClients, keepLog,
  }

  /// The batch `ws` of the journal `j` leaves for the node `l`, that the batcher
  /// thinks leads: the whole lane in the order the
  /// writes came, or one write over the limits, once its lane is empty.
  action Flush(l: int, j: int, ws: List[int]): bool = all {
    l == guess,
    ws != List(),
    or {
      ws == lanes.get(j),
      all {
        lanes.get(j) == List(),
        ws.length() == 1,
        writes.keys().contains(ws[0]),
        writes.get(ws[0]).jr == j,
        not(fits(ws)),
      },
    },
    lanes' = lanes.set(j, List()),
    batches' = batches.union(Set({ jr: j, ws: ws })),
    held' = held, guess' = guess,
    results' = results, answers' = answers,
    keepLimits, keepClients, keepLog,
  }

  /// A node refused a batch that the batcher sent: it holds it.
  action Hold(j: int, ws: List[int]): bool = all {
    batches.contains({ jr: j, ws: ws }),
    held' = held.append({ jr: j, ws: ws }),
    lanes' = lanes, guess' = guess,
    batches' = batches, results' = results, answers' = answers,
    keepLimits, keepClients, keepLog,
  }

  /// The batcher hears that the node `l` leads. When it did not know, it sends
  /// each held batch to `l`: `again`, in the order they came back. `dests` has
  /// the nodes that it sends to.
  action Learn(l: int, dests: Set[int], again: List[Batch]): bool = all {
    led.contains(l),
    again == if (l == guess) List() else held,
    dests == if (again == List()) Set() else Set(l),
    held' = if (l == guess) held else List(),
    guess' = l,
    lanes' = lanes,
    batches' = batches, results' = results, answers' = answers,
    keepLimits, keepClients, keepLog,
  }

  /// The batcher crashes. It has no disk, so it loses its lanes and the batches
  /// that it holds.
  action CrashBatcher = all {
    lanes' = lanes.keys().mapBy(_ => List()),
    held' = List(),
    guess' = 0,
    batches' = batches, results' = results, answers' = answers,
    keepLimits, keepClients, keepLog,
  }

  /// The node `l` leads now.
  action Elect(l: int): bool = all {
    leader' = l,
    led' = led.union(Set(l)),
    ends' = ends, ran' = ran,
    batches' = batches, results' = results, answers' = answers,
    keepLimits, keepClients, keepBatcher,
  }

  /// The replica runs `ws` in order: what ran and where the journal `j` ends
  /// after it, and the results. The client table skips a write when its client
  /// ran it or a later one in this journal. It answers the last write of a
  /// client again, and an older one not at all.
  def landing(j: int, ws: List[int]): { ran: int -> int, end: int, out: List[Range] } =
    ws.foldl({ ran: ran, end: ends.get(j), out: List() }, (log, t) => {
      val w = writes.get(t)
      val same = log.ran.keys().filter(u => writes.get(u).writer == w.writer and writes.get(u).jr == j)
      if (same.exists(u => writes.get(u).k > w.k)) log
      else if (same.contains(t))
        { ...log, out: log.out.append({ tok: t, seq: log.ran.get(t), n: w.n }) }
      else {
        ran: log.ran.put(t, log.end),
        end: log.end + w.n,
        out: log.out.append({ tok: t, seq: log.end, n: w.n }),
      }
    })

  /// The batch `ws` lands at the end `seq` of its journal `j`, with the results
  /// `out`.
  action Land(j: int, ws: List[int], seq: int, out: List[Range]): bool = {
    val log = landing(j, ws)
    all {
      batches.contains({ jr: j, ws: ws }),
      seq == ends.get(j),
      out == log.out,
      ran' = log.ran,
      ends' = ends.set(j, log.end),
      results' = results.union(Set(log.out)),
      leader' = leader, led' = led,
      batches' = batches, answers' = answers,
      keepLimits, keepClients, keepBatcher,
    }
  }

  /// An unbatcher takes the results `batch`, and sends the answers `out`: one
  /// for each result, in order.
  action Scatter(batch: List[Range], out: List[Range]): bool = all {
    results.contains(batch),
    out == batch,
    answers' = answers.union(out.foldl(Set(), (sent, r) => sent.union(Set(r)))),
    batches' = batches, results' = results,
    keepLimits, keepClients, keepBatcher, keepLog,
  }

  /// The client `w` hears that its write `t` has the `n` records from `seq`. It
  /// stops waiting when it waits for `t`.
  action Answer(w: int, t: int, seq: int, n: int): bool = all {
    answers.contains({ tok: t, seq: seq, n: n }),
    writes.get(t).writer == w,
    waits' = if (waits.get(w) == t) waits.set(w, 0) else waits,
    writes' = writes,
    batches' = batches, results' = results, answers' = answers,
    keepLimits, keepBatcher, keepLog,
  }

  /// The bounds of `step`.
  pure val COUNTS = 1.to(2)
  pure val LANE = 3

  /// One step of anybody, for the checkers. A message that changes nothing when
  /// it comes again is not a step here.
  action step = any {
    {
      nondet w = waits.keys().oneOf()
      nondet k = COUNTS.oneOf()
      nondet j = lanes.keys().oneOf()
      nondet n = 0.to(maxRecords + 1).oneOf()
      Write(w, w * 10 + k, k, j, n, n)
    },
    all {
      writes.keys() != Set(),
      nondet t = writes.keys().oneOf()
      all {
        waits.get(writes.get(t).writer) == t,
        lanes.get(writes.get(t).jr).length() < LANE,
        Push(t),
      }
    },
    {
      nondet j = lanes.keys().oneOf()
      Flush(guess, j, lanes.get(j))
    },
    all {
      writes.keys() != Set(),
      nondet t = writes.keys().oneOf()
      Flush(guess, writes.get(t).jr, List(t))
    },
    all {
      batches != Set(),
      held.length() < 2,
      nondet b = batches.oneOf()
      Hold(b.jr, b.ws)
    },
    {
      nondet l = led.oneOf()
      val again = if (l == guess) List() else held
      Learn(l, if (again == List()) Set() else Set(l), again)
    },
    CrashBatcher,
    { nondet l = Set(0, 1).oneOf() Elect(l) },
    all {
      batches != Set(),
      nondet b = batches.oneOf()
      Land(b.jr, b.ws, ends.get(b.jr), landing(b.jr, b.ws).out)
    },
    all {
      results != Set(),
      nondet batch = results.oneOf()
      Scatter(batch, batch)
    },
    all {
      answers != Set(),
      nondet a = answers.oneOf()
      Answer(writes.get(a.tok).writer, a.tok, a.seq, a.n)
    },
  }

  /// How many writes wait in the lanes, and how many batches are held.
  val pending: int = lanes.keys().fold(0, (sum, j) => sum + lanes.get(j).length())
  val holds: int = held.length()

  /// A batch of more than one write is within the limits.
  val batchesFit = batches.forall(b => b.ws.length() > 1 implies fits(b.ws))
  /// Each write of a batch is of the journal of the batch.
  val oneJournal = batches.forall(b =>
    b.ws.indices().forall(i => writes.get(b.ws[i]).jr == b.jr))
  /// Each write is in its journal once: no two ranges share a record, and the
  /// journal has no other record.
  val ranOnce = ends.keys().forall(j => {
    val here = ran.keys().filter(t => writes.get(t).jr == j)
    and {
      here.fold(0, (sum, t) => sum + writes.get(t).n) == ends.get(j),
      here.forall(t => here.forall(u => or {
        t == u,
        ran.get(t) + writes.get(t).n <= ran.get(u),
        ran.get(u) + writes.get(u).n <= ran.get(t),
      })),
    }
  })
  /// An answer names the records of its write.
  val answersAreTrue = answers.forall(a => and {
    ran.keys().contains(a.tok),
    ran.get(a.tok) == a.seq,
    writes.get(a.tok).n == a.n,
  })
  val safe = and { batchesFit, oneJournal, ranOnce, answersAreTrue }

  /// The states that some walk must reach.
  val merged = batches.exists(b => b.ws.length() > 1)
  val answered = answers.exists(a => ran.keys().contains(a.tok) and a.seq > 0 and a.n > 0)
  val heldTwo = held.length() > 1

  /// The controls of the reachability claims: `quint run --invariant neverMerged`
  /// must find a run that breaks it.
  val neverMerged = not(merged)
  val neverAnswered = not(answered)
}

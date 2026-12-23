// Scenes for the tests of the paper walkthroughs only: they use each op and
// each kind of scene (src/papers.ts), and no page of the site shows them.
// src/lib/papers.test.mjs checks and folds them, and tests/smoke.spec.mjs puts
// them in the page of a topic.
const acceptors = (row, ids) => ids.map((id, c) => ({ id, kind: "acceptor", label: id, at: [c, row] }));

export const STAGE = {
  title: "Two quorums that meet",
  grid: [3, 5],
  actors: [
    { id: "s", kind: "server", label: "a server with a long name", at: [0, 0] },
    { id: "p", kind: "proposer", label: "p1", at: [1, 0] },
    { id: "ns", kind: "log", label: "name service", at: [2, 0] },
    { id: "m1", kind: "matchmaker", label: "m1", at: [0, 1] },
    { id: "m2", kind: "matchmaker", label: "m2", at: [1, 1] },
    { id: "m3", kind: "matchmaker", label: "m3", at: [2, 1] },
    ...acceptors(2, ["a1", "a2", "a3"]),
    ...acceptors(3, ["b1", "b2", "b3"]),
    { id: "l", kind: "learner", label: "l1", at: [0, 4] },
    { id: "r", kind: "replica", label: "r1", at: [2, 4], hidden: true },
  ],
  groups: [
    { id: "C0", title: "configuration C0", members: ["a1", "a2", "a3"] },
    { id: "C1", title: "configuration C1", members: ["b1", "b2", "b3"] },
  ],
  steps: [
    { say: "A message to `C1` crosses the rows of the matchmakers and of `C0`.",
      do: [
        { op: "msg", from: "p", to: ["b1", "b2", "b3"], label: "Phase2A(1, x)" },
        { op: "slots", id: "l", cells: [{ label: "x", state: "chosen" }, { label: "", state: "hole" }, { label: "w", state: "executed" }, { label: "v", state: "faulty" }] },
        { op: "mark", id: "s", state: "voted" },
        { op: "show", id: "r" },
      ] },
    { say: "The answers go back up, one is lost, and `p1` writes to the name service.",
      do: [
        { op: "msg", from: "a1", to: "p", label: "Phase1B(1)" },
        { op: "msg", from: "a2", to: "p", label: "Phase1B(1)" },
        { op: "msg", from: "a3", to: "p", label: "Phase1B(1)", lost: true },
        { op: "msg", from: "p", to: "ns", label: "C1" },
      ] },
    { say: "Phase 1 quorum.",
      do: [{ op: "lit", set: "p1", ids: ["a1", "a2"], title: "Phase 1 quorum of C0" }] },
    { say: "A Phase 2 quorum of the same acceptors shares `a2` with it, and `a2` is the bottleneck.",
      do: [
        { op: "lit", set: "p2", ids: ["a2", "a3"], title: "Phase 2 quorum of C0" },
        { op: "meter", id: "a1", value: 0.4, label: "40% busy" },
        { op: "meter", id: "a2", value: 1.3, label: "130% asked" },
        { op: "meter", id: "a3", value: 0.4, label: "40% busy" },
        { op: "mark", id: "a2", state: "hot" },
      ] },
    { say: "Every acceptor of `C1` tells both learners.",
      do: [
        { op: "lit", set: "p1", ids: null },
        { op: "mark", id: "s", state: "wrong" },
        { op: "mark", id: "C0", state: "wrong" },
        { op: "msg", from: "b1", to: ["l", "r"], label: "Phase2B(1)" },
        { op: "msg", from: "b2", to: ["l", "r"], label: "Phase2B(1)" },
        { op: "msg", from: "b3", to: ["l", "r"], label: "Phase2B(1)" },
      ] },
  ],
};

// The second set of scenes: named marks and paths, a meter that goes, long slots,
// a limit, a free line, links, and spans with no end.
export const STAGE2 = {
  title: "Two kinds of path, and long slots",
  grid: [2, 4],
  marks: { chosen: "fits", down: "does not fit" },
  paths: ["the command", "the id only"],
  actors: [
    { id: "d", kind: "disseminator", label: "d1", at: [0, 0] },
    { id: "s", kind: "stabilizer", label: "s1", at: [1, 0] },
    ...["x1", "x2"].map((id, c) => ({ id, kind: "acceptor", label: id, at: [c, 1] })),
    { id: "r", kind: "replica", label: "r1", at: [0, 2] },
    { id: "q", kind: "replica", label: "r2", at: [1, 2] },
    { id: "z", kind: "log", label: "the log", at: [0, 3] },
  ],
  groups: [{ id: "X", title: "acceptors", members: ["x1", "x2"] }],
  steps: [
    { say: "The command goes one way and its id another.",
      do: [
        { op: "msg", from: "d", to: "x1", label: "x" },
        { op: "msg", from: "d", to: "s", label: "id 7", dashed: true },
        { op: "mark", id: "x1", state: "chosen" }, { op: "mark", id: "x2", state: "down" },
        { op: "meter", id: "d", value: 0.9, label: "90% busy" },
        { op: "slots", id: "r", cells: [{ label: "4-1002: no-op", state: "chosen" }, { label: "1003: x", state: "pending" }] },
        { op: "slots", id: "q", cells: ["1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12"].map((label) => ({ label, state: "executed" })) },
      ] },
    { say: "The bar goes.", do: [{ op: "meter", id: "d", value: null }, { op: "slots", id: "z", cells: [{ label: "aVeryLongWordThatIsWiderThanItsBox/ofThePhone" }] }] },
  ],
};

export const CHART2 = {
  kind: "chart",
  title: "A limit, and latency against throughput",
  unit: "ms",
  max: 10,
  bars: [{ id: "bar", label: "read from the figure", value: 4, about: true }],
  lines: [
    { id: "l1", name: "one", free: true, points: [[1, 1], [40, 2], [55, 4], [50, 9]] },
    ...[2, 3, 4, 5].map((n) => ({ id: `l${n}`, name: `line ${n}`, points: [[1, n], [60, n + 1]] })),
  ],
  rules: [{ id: "cap", label: "the limit", value: 8 }],
  x: "thousand commands/s",
  y: "latency",
  steps: [
    { say: "The bar has a value from a figure.", do: [{ op: "show", id: "bar" }] },
    { say: "The latency grows and the throughput falls.", do: [{ op: "show", id: "l1" }, { op: "point", line: "l1", at: 2, note: "the peak" }] },
    { say: "The limit.", do: [{ op: "show", id: "cap" }] },
    { say: "Five lines.", do: [{ op: "show", id: ["l2", "l3", "l4", "l5"] }, { op: "hide", id: "cap" }] },
  ],
};

export const TIMELINE2 = {
  kind: "timeline",
  title: "What comes first",
  lanes: [{ id: "a", label: "leader 1" }, { id: "b", label: "leader 2" }, { id: "c", label: "client", hidden: true }],
  marks: { chosen: "in the order" },
  spans: [
    { id: "w1", lane: "a", from: 0, to: 10, label: "write 1" },
    { id: "w2", lane: "a", from: 10, to: 20, label: "write 2" },
    { id: "w3", lane: "a", from: 20, to: 30, label: "write 3" },
    { id: "o", lane: "b", from: 25, to: null, label: "leads round 1" },
    { id: "n", lane: "b", from: 60, open: true, label: "leads round 2", hidden: true },
    { id: "r", lane: "c", from: 70, to: 90, label: "read" },
  ],
  steps: [
    { say: "The round has no end yet.", do: [{ op: "pin", id: "o", at: 40, label: "index 3" }] },
    { say: "It ends, and the next one starts there.",
      do: [{ op: "close", id: "o", to: 60 }, { op: "show", id: "n" }, { op: "unpin", id: "o", at: 40 }, { op: "mark", id: "w1", state: "chosen" },
        { op: "link", from: "o", to: "n", label: "o before n" }] },
    { say: "The client reads after the third write.",
      do: [{ op: "show", id: "c" }, { op: "link", from: "w3", to: "r", label: "w3 before r" }, { op: "link", from: "w1", to: "w2" }] },
    { say: "One link goes.", do: [{ op: "unlink", from: "w3", to: "r" }] },
  ],
};

export const CHART = {
  kind: "chart",
  title: "Bars and lines",
  unit: "commands/s",
  max: 100000,
  bars: [
    { id: "one", label: "Multi-Paxos", value: 25000 },
    { id: "two", label: "With proxy leaders", value: 70000, note: "the acceptors are now the bottleneck" },
  ],
  lines: [
    { id: "a", name: "f = 1", points: [[1, 5000], [10, 40000], [50, 81000], [100, 90000]] },
    { id: "b", name: "f = 2", points: [[1, 4000], [10, 30000], [50, 52000], [100, 55000]] },
  ],
  x: "clients",
  y: "throughput",
  steps: [
    { say: "The first bar.", do: [{ op: "show", id: "one" }] },
    { say: "The second bar.", do: [{ op: "show", id: "two" }] },
    { say: "The first line.", do: [{ op: "show", id: "a" }] },
    { say: "The second line, and a point on the first.", do: [{ op: "show", id: "b" }, { op: "point", line: "a", at: 2, note: "the knee" }] },
    { say: "The first line goes.", do: [{ op: "hide", id: "a" }, { op: "point", line: "b", at: 1 }] },
  ],
};

export const TIMELINE = {
  kind: "timeline",
  title: "Operations that overlap",
  lanes: [{ id: "c1", label: "client 1" }, { id: "c2", label: "client 2" }],
  spans: [
    { id: "w", lane: "c1", from: 0, to: 40, label: "write x = 1" },
    { id: "w2", lane: "c1", from: 30, to: 60, label: "write x = 2" },
    { id: "r", lane: "c2", from: 50, to: 90, label: "read x", hidden: true },
  ],
  ticks: [{ at: 40, label: "x = 1 is chosen" }, { at: 45, label: "the leader fails" }],
  steps: [
    { say: "Two writes overlap." },
    { say: "A read starts after the first write ends.", do: [{ op: "show", id: "r" }, { op: "pin", id: "w", at: 20, label: "log index 3" }] },
    { say: "The read has its point too.",
      do: [{ op: "pin", id: "r", at: 55, label: "log index 4" }, { op: "pin", id: "r", at: 60, label: "read point" }, { op: "mark", id: "w", state: "chosen" }] },
    { say: "The second write is not in the proof.", do: [{ op: "hide", id: "w2" }, { op: "mark", id: "r", state: "wrong" }] },
  ],
};

// Section 6, "MultiPaxos", and Figure 8: the log of the figure (α = 4).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The new acceptors are a value in the log",
  grid: [2, 2],
  actors: [
    { id: "p1", kind: "leader", label: "p1", at: [0, 0] },
    { id: "p2", kind: "leader", label: "p2", at: [1, 0], hidden: true },
    { id: "n", kind: "acceptor", label: "N", at: [0, 1] },
    { id: "q", kind: "acceptor", label: "N'", at: [1, 1] },
  ],
  steps: [
    { say: "Figure 8 of the paper: the leader chose `a`, `b` and `c` with the acceptors `N`. It must replace `N` with `N'`.",
      do: [
        { op: "slots", id: "p1", cells: [{ label: "0:a", state: "chosen" }, { label: "1:b", state: "chosen" }, { label: "2:c", state: "chosen" }, { label: "3", state: "empty" }, { label: "4", state: "empty" }, { label: "5", state: "empty" }, { label: "6", state: "empty" }, { label: "7", state: "empty" }, { label: "8", state: "empty" }] },
        { op: "set", id: "n", lines: ["slots 0 to …"] },
      ] },
    { say: "The leader proposes the new set `N'` as a value, in slot 3.",
      do: [
        { op: "msg", from: "p1", to: "n", label: "Phase2A(3: N')" },
        { op: "slots", id: "p1", cells: [{ label: "0:a", state: "chosen" }, { label: "1:b", state: "chosen" }, { label: "2:c", state: "chosen" }, { label: "3:N'", state: "pending" }, { label: "4", state: "empty" }, { label: "5", state: "empty" }, { label: "6", state: "empty" }, { label: "7", state: "empty" }, { label: "8", state: "empty" }] },
      ] },
    { say: "`N'` is chosen in slot 3. With `α = 4`, the new acceptors start at slot `3 + 4 = 7`.",
      do: [
        { op: "msg", from: "n", to: "p1", label: "Phase2B(3)" },
        { op: "slots", id: "p1", cells: [{ label: "0:a", state: "chosen" }, { label: "1:b", state: "chosen" }, { label: "2:c", state: "chosen" }, { label: "3:N'", state: "chosen" }, { label: "4", state: "empty" }, { label: "5", state: "empty" }, { label: "6", state: "empty" }, { label: "7", state: "empty" }, { label: "8", state: "empty" }] },
        { op: "set", id: "n", lines: ["slots 0 to 6"] },
        { op: "set", id: "q", lines: ["slots 7 to …"] },
        { op: "mark", id: "q", state: "new" },
      ] },
    { say: "Slots 4, 5 and 6 still go to `N`. There is one command `d`, and no-ops fill the other two slots.",
      do: [
        { op: "msg", from: "p1", to: "n", label: "Phase2A(4: d, 5-6: no-op)" },
        { op: "slots", id: "p1", cells: [{ label: "0:a", state: "chosen" }, { label: "1:b", state: "chosen" }, { label: "2:c", state: "chosen" }, { label: "3:N'", state: "chosen" }, { label: "4:d", state: "pending" }, { label: "5:no-op", state: "pending" }, { label: "6:no-op", state: "pending" }, { label: "7", state: "empty" }, { label: "8", state: "empty" }] },
      ] },
    { do: [
        { op: "msg", from: "n", to: "p1", label: "Phase2B(4-6)" },
        { op: "slots", id: "p1", cells: [{ label: "0:a", state: "chosen" }, { label: "1:b", state: "chosen" }, { label: "2:c", state: "chosen" }, { label: "3:N'", state: "chosen" }, { label: "4:d", state: "chosen" }, { label: "5:no-op", state: "chosen" }, { label: "6:no-op", state: "chosen" }, { label: "7", state: "empty" }, { label: "8", state: "empty" }] },
      ] },
    { say: "From slot 7, the acceptors `N'` choose the values.",
      do: [
        { op: "msg", from: "p1", to: "q", label: "Phase2A(7: e, 8: f)" },
        { op: "slots", id: "p1", cells: [{ label: "0:a", state: "chosen" }, { label: "1:b", state: "chosen" }, { label: "2:c", state: "chosen" }, { label: "3:N'", state: "chosen" }, { label: "4:d", state: "chosen" }, { label: "5:no-op", state: "chosen" }, { label: "6:no-op", state: "chosen" }, { label: "7:e", state: "pending" }, { label: "8:f", state: "pending" }] },
      ] },
    { do: [
        { op: "msg", from: "q", to: "p1", label: "Phase2B(7-8)" },
        { op: "slots", id: "p1", cells: [{ label: "0:a", state: "chosen" }, { label: "1:b", state: "chosen" }, { label: "2:c", state: "chosen" }, { label: "3:N'", state: "chosen" }, { label: "4:d", state: "chosen" }, { label: "5:no-op", state: "chosen" }, { label: "6:no-op", state: "chosen" }, { label: "7:e", state: "chosen" }, { label: "8:f", state: "chosen" }] },
      ] },
    { say: "Figure 8 ends here, and the rest is our example. `p1` fails, and the new leader `p2` has an old log that never saw slot 3.",
      do: [
        { op: "mark", id: "p1", state: "down" },
        { op: "show", id: "p2" },
        { op: "slots", id: "p2", cells: [{ label: "0:a", state: "chosen" }, { label: "1:b", state: "chosen" }, { label: "2: ?", state: "hole" }] },
      ] },
    { say: "So `p2` asks `N`. If somebody shut down `N` too early, no acceptor answers, and `p2` does not know about `N'`.",
      do: [
        { op: "mark", id: "n", state: "retired" },
        { op: "msg", from: "p2", to: "n", label: "Phase1A", lost: true },
        { op: "set", id: "p2", lines: ["who are the acceptors?"] },
      ] },
  ],
};
export default scene;

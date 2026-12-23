// Section 6, "MultiPaxos", the third advantage: a small α and a large α (the
// numbers are an example of ours).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A small α, then a large α",
  grid: [3, 3],
  actors: [
    { id: "c", kind: "client", label: "c1", at: [1, 0] },
    { id: "p", kind: "leader", label: "p1", at: [1, 1] },
    { id: "n", kind: "acceptor", label: "N", at: [0, 2] },
    { id: "q", kind: "acceptor", label: "N'", at: [2, 2] },
  ],
  steps: [
    { say: "Our example starts with `α = 2`: the leader may have at most two open slots.",
      do: [
        { op: "set", id: "p", lines: ["α = 2"] },
        { op: "slots", id: "p", cells: [{ label: "0:a", state: "pending" }, { label: "1:b", state: "pending" }, { label: "2", state: "empty" }, { label: "3", state: "empty" }] },
        { op: "msg", from: "p", to: "n", label: "Phase2A(0: a, 1: b)" },
      ] },
    { say: "A third write arrives. It must wait, although no reconfiguration is in progress.",
      do: [
        { op: "msg", from: "c", to: "p", label: "c" },
        { op: "set", id: "p", lines: ["α = 2", "c waits"] },
      ] },
    { say: "Slot 0 is chosen, so `c` can start. A small `α` makes the normal case slower.",
      do: [
        { op: "msg", from: "n", to: "p", label: "Phase2B(0)" },
        { op: "set", id: "p", lines: ["α = 2"] },
        { op: "slots", id: "p", cells: [{ label: "0:a", state: "chosen" }, { label: "1:b", state: "pending" }, { label: "2:c", state: "pending" }, { label: "3", state: "empty" }] },
      ] },
    { do: [{ op: "msg", from: "p", to: "n", label: "Phase2A(2: c)" }] },
    { say: "Now take `α = 1000`. Slots 0 to 2 are chosen, and no write waits.",
      do: [
        { op: "set", id: "p", lines: ["α = 1000"] },
        { op: "slots", id: "p", cells: [{ label: "0-2", state: "chosen" }, { label: "3", state: "empty" }] },
      ] },
    { say: "A machine of `N` fails, so the leader proposes the new set `N'` in slot 3.",
      do: [
        { op: "set", id: "n", lines: ["1 machine down"] },
        { op: "msg", from: "p", to: "n", label: "Phase2A(3: N')" },
        { op: "slots", id: "p", cells: [{ label: "0-2", state: "chosen" }, { label: "3:N'", state: "pending" }] },
      ] },
    { say: "`N'` starts only at slot `3 + 1000 = 1003`. Before that, 999 slots still need the damaged set `N`.",
      do: [
        { op: "msg", from: "n", to: "p", label: "Phase2B(3)" },
        { op: "slots", id: "p", cells: [{ label: "0-2", state: "chosen" }, { label: "3:N'", state: "chosen" }, { label: "4-1002", state: "empty" }, { label: "1003", state: "empty" }] },
        { op: "set", id: "q", lines: ["from 1003"] },
        { op: "mark", id: "q", state: "new" },
      ] },
    { say: "The leader can fill the distance with no-ops.",
      do: [
        { op: "msg", from: "p", to: "n", label: "Phase2A(4-1002: no-op)" },
        { op: "slots", id: "p", cells: [{ label: "0-2", state: "chosen" }, { label: "3:N'", state: "chosen" }, { label: "4-1002: no-op", state: "pending" }, { label: "1003", state: "empty" }] },
      ] },
    { say: "The paper says that the leader cannot process a write while it runs Phase 2 for the no-ops. So `d` waits one round trip, or the protocol needs more code.",
      do: [
        { op: "msg", from: "c", to: "p", label: "d" },
        { op: "set", id: "p", lines: ["α = 1000", "d waits"] },
      ] },
  ],
};
export default scene;

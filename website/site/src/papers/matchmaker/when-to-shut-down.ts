// Section 4.5: the garbage collection of a whole log, in the order of the
// summary of the paper.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The three conditions, then the confirmation",
  grid: [3, 3],
  actors: [
    { id: "r1", kind: "replica", label: "r1", at: [0, 0] },
    { id: "r2", kind: "replica", label: "r2", at: [1, 0] },
    { id: "r3", kind: "replica", label: "r3", at: [2, 0] },
    { id: "p", kind: "leader", label: "pi", at: [1, 1] },
    { id: "a", kind: "acceptor", label: "Ci-1", at: [0, 2] },
    { id: "m", kind: "matchmaker", label: "m1-m3", at: [1, 2] },
    { id: "b", kind: "acceptor", label: "Ci", at: [2, 2] },
  ],
  steps: [
    { say: "Our example: Phase 1 of round `i` is complete. Slots 0 and 1 are chosen, slots 2 and 3 are in progress, and the others are not used.",
      do: [
        { op: "slots", id: "p", cells: [{ label: "0:a", state: "chosen" }, { label: "1:b", state: "chosen" }, { label: "2:c", state: "pending" }, { label: "3:d", state: "pending" }, { label: "4", state: "empty" }, { label: "5", state: "empty" }] },
        { op: "set", id: "m", lines: ["i-1: Ci-1", "i: Ci"] },
      ] },
    { say: "Region 3, not used: Phase 1 found no vote there. So Scenario 2 holds immediately.",
      do: [{ op: "set", id: "p", lines: ["Region 3 ok"] }] },
    { say: "Region 2, in progress: the leader runs Phase 2 on `Ci`.",
      do: [{ op: "msg", from: "p", to: "b", label: "Phase2A(i, 2: c, 3: d)" }] },
    { say: "Both values are chosen in round `i`. So Scenario 1 holds for Region 2.",
      do: [
        { op: "msg", from: "b", to: "p", label: "Phase2B(i)" },
        { op: "slots", id: "p", cells: [{ label: "0:a", state: "chosen" }, { label: "1:b", state: "chosen" }, { label: "2:c", state: "chosen" }, { label: "3:d", state: "chosen" }, { label: "4", state: "empty" }, { label: "5", state: "empty" }] },
        { op: "set", id: "p", lines: ["Region 3 ok", "Region 2 ok"] },
      ] },
    { say: "Region 1, chosen before: the leader makes sure that the replicas store these slots. The paper names no message for this.",
      do: [
        { op: "msg", from: "p", to: ["r1", "r2"], label: "0: a, 1: b" },
        { op: "msg", from: "p", to: "r3", label: "0: a, 1: b", lost: true },
        { op: "set", id: "r1", lines: ["0: a, 1: b"] },
        { op: "set", id: "r2", lines: ["0: a, 1: b"] },
      ] },
    { say: "`f+1 = 2` of the `2f+1 = 3` replicas confirm. That is sufficient, although `r3` missed the message.",
      do: [
        { op: "msg", from: "r1", to: "p", label: "stored" },
        { op: "msg", from: "r2", to: "p", label: "stored" },
        { op: "mark", id: "r1", state: "quorum" },
        { op: "mark", id: "r2", state: "quorum" },
      ] },
    { say: "Then the leader informs a Phase 2 quorum of `Ci` that the replicas store these slots.",
      do: [
        { op: "msg", from: "p", to: "b", label: "0, 1 are stored" },
        { op: "set", id: "b", lines: ["0, 1:", "stored"] },
      ] },
    { say: "The quorum confirms, so Scenario 3 holds for Region 1. The paper names no message for this answer.",
      do: [
        { op: "msg", from: "b", to: "p", label: "informed" },
        { op: "set", id: "p", lines: ["Region 3 ok", "Region 2 ok", "Region 1 ok"] },
      ] },
    { say: "Each slot now has its scenario. The leader sends the garbage collection of round `i`.",
      do: [
        { op: "msg", from: "p", to: "m", label: "GarbageA(i)" },
        { op: "set", id: "m", lines: ["w = i", "i: Ci"] },
      ] },
    { say: "It waits for `f+1` answers. Before that, a new proposer can still find `Ci-1` and need it.",
      do: [
        { op: "msg", from: "m", to: "p", label: "GarbageB(i)" },
        { op: "mark", id: "m", state: "quorum" },
      ] },
    { say: "Now the machines of `Ci-1` can shut down.",
      do: [{ op: "mark", id: "a", state: "retired" }] },
  ],
};
export default scene;

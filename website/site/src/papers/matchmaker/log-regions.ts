// Section 4.1, Figures 4 and 5: Phase 1 of a new leader, and the three regions
// of the log (kc = 2, kp = 5, f = 1).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "One Phase 1 for the whole log",
  grid: [3, 3],
  actors: [
    { id: "R1", kind: "log", label: "0 to 2", at: [0, 0] },
    { id: "R2", kind: "log", label: "3 to 5", at: [1, 0] },
    { id: "R3", kind: "log", label: "6 to 8 …", at: [2, 0] },
    { id: "c", kind: "client", label: "c1", at: [0, 1] },
    { id: "p", kind: "leader", label: "p1", at: [1, 1] },
    { id: "r", kind: "replica", label: "r1, r2", at: [2, 1] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 2] },
  ],
  groups: [
    { id: "L", title: "what p1 knows of the log", members: ["R1", "R2", "R3"] },
    { id: "C", title: "configuration C", members: ["a1", "a2", "a3"] },
  ],
  steps: [
    { say: "The slots are those of Figure 5 of the paper. The new leader `p1` starts round `i`, and at first it knows nothing about them.",
      do: [
        { op: "set", id: "p", lines: ["round i"] },
        { op: "slots", id: "R1", cells: [{ label: "?" }, { label: "?" }, { label: "?" }] },
        { op: "slots", id: "R2", cells: [{ label: "?" }, { label: "?" }, { label: "?" }] },
        { op: "slots", id: "R3", cells: [{ label: "?" }, { label: "?" }, { label: "?" }] },
      ] },
    { say: "The replicas tell it that all slots up to 2 are chosen. This is the commit index, `kc = 2`.",
      do: [
        { op: "msg", from: "r", to: "p", label: "chosen up to 2" },
        { op: "set", id: "R1", lines: ["Region 1"] },
        { op: "slots", id: "R1", cells: [{ label: "a", state: "chosen" }, { label: "b", state: "chosen" }, { label: "c", state: "chosen" }] },
        { op: "set", id: "p", lines: ["round i", "kc = 2"] },
      ] },
    { say: "One `Phase1A(i)` is the message for every slot after 2, also for the slots that nobody used.",
      do: [{ op: "msg", from: "p", to: ["a1", "a2"], label: "Phase1A(i)" }] },
    { say: "An acceptor answers only for the slots in which it voted.",
      do: [{ op: "msg", from: "a1", to: "p", label: "Phase1B, slot 3: d" }] },
    { do: [{ op: "msg", from: "a2", to: "p", label: "Phase1B, slot 5: e" }] },
    { say: "The last reported slot is 5. This is the pending index, `kp = 5`, and nothing is chosen after it.",
      do: [
        { op: "set", id: "R2", lines: ["Region 2"] },
        { op: "slots", id: "R2", cells: [{ label: "d?", state: "pending" }, { label: "", state: "hole" }, { label: "e?", state: "pending" }] },
        { op: "set", id: "R3", lines: ["Region 3"] },
        { op: "slots", id: "R3", cells: [{ label: "", state: "empty" }, { label: "", state: "empty" }, { label: "", state: "empty" }] },
        { op: "set", id: "p", lines: ["round i", "kc = 2", "kp = 5"] },
      ] },
    { say: "The leader proposes `d` and `e` again. It proposes a no-op for slot 4, which is a hole.",
      do: [{ op: "msg", from: "p", to: ["a1", "a2", "a3"], label: "Phase2A, 3: d, 4: no-op, 5: e" }] },
    { say: "At the same time it accepts new commands. The command `f` gets the first slot of Region 3.",
      do: [
        { op: "msg", from: "c", to: "p", label: "f" },
        { op: "slots", id: "R3", cells: [{ label: "f", state: "pending" }, { label: "", state: "empty" }, { label: "", state: "empty" }] },
      ] },
    { do: [{ op: "msg", from: "p", to: ["a1", "a2", "a3"], label: "Phase2A, slot 6: f" }] },
    { say: "A Phase 2 quorum votes for each of these slots, and all are chosen.",
      do: [
        { op: "msg", from: "a1", to: "p", label: "Phase2B, slots 3 to 6" },
        { op: "msg", from: "a2", to: "p", label: "Phase2B, slots 3 to 6" },
        { op: "slots", id: "R2", cells: [{ label: "d", state: "chosen" }, { label: "no-op", state: "chosen" }, { label: "e", state: "chosen" }] },
        { op: "slots", id: "R3", cells: [{ label: "f", state: "chosen" }, { label: "", state: "empty" }, { label: "", state: "empty" }] },
      ] },
    { say: "The replicas execute the log in order, and one replica answers the client.",
      do: [{ op: "msg", from: "p", to: "r", label: "slots 3 to 6 chosen" }] },
    { do: [{ op: "msg", from: "r", to: "c", label: "result of f" }] },
  ],
};
export default scene;

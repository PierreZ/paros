// Section 3.2, "Decouple", paragraph 1: a read quorum and a write quorum must
// meet. The paper gives the rule and no run. This run is our example of a wrong
// choice; which-quorums-meet-right.ts has the right one, on the same machines.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A wrong choice: two quorums that do not meet",
  grid: [3, 4],
  actors: [
    { id: "l1", kind: "proxy-leader", label: "l1", at: [0, 0] },
    { id: "p1", kind: "leader", label: "p1", at: [2, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a4", kind: "acceptor", label: "a4", at: [0, 2] },
    { id: "a5", kind: "acceptor", label: "a5", at: [1, 2] },
    { id: "p2", kind: "proposer", label: "p2", at: [0, 3] },
  ],
  marks: { wrong: "two commands in one entry" },
  steps: [
    { say: "A smaller grid: 2 rows, 2 columns. The next page adds column 3, with `a3` and `a6`.",
      do: [{ op: "set", id: "p1", lines: ["leader"] }] },
    { say: "A wrong choice, in our example: the write quorum is `{a1, a4}` and the read quorum is `{a2, a5}`. They share no acceptor.",
      do: [
        { op: "lit", set: "write", ids: ["a1", "a4"], title: "write quorum" },
        { op: "lit", set: "read", ids: ["a2", "a5"], title: "read quorum" },
      ] },
    { say: "The leader sends command `x`, for log entry 0, to the proxy leader.",
      do: [{ op: "msg", from: "p1", to: "l1", label: "Phase2a⟨0, x⟩" }] },
    { say: "Phase 2: the proxy leader asks every acceptor of the write quorum.",
      do: [{ op: "msg", from: "l1", to: ["a1", "a4"], label: "Phase2a⟨0, x⟩" }] },
    { say: "`a1` and `a4` vote for `x`. The write quorum is full, so `x` is chosen.",
      do: [
        { op: "msg", from: "a1", to: "l1", label: "Phase2b⟨0, x⟩" },
        { op: "msg", from: "a4", to: "l1", label: "Phase2b⟨0, x⟩" },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a4", state: "voted" },
        { op: "set", id: "a1", lines: ["0:x"] },
        { op: "set", id: "a4", lines: ["0:x"] },
        { op: "mark", id: "l1", state: "chosen" },
        { op: "set", id: "l1", lines: ["0:x chosen"] },
      ] },
    { say: "The leader fails.",
      do: [
        { op: "mark", id: "p1", state: "down" },
        { op: "set", id: "p1", lines: [] },
      ] },
    { say: "`p2` is the new leader, with a higher round. It runs Phase 1 on the read quorum.",
      do: [
        { op: "msg", from: "p2", to: ["a2", "a5"], label: "Phase1a" },
        { op: "set", id: "p2", lines: ["new leader"] },
      ] },
    { say: "`a2` and `a5` never saw `x`. They answer: no vote.",
      do: [
        { op: "msg", from: "a2", to: "p2", label: "Phase1b: no vote" },
        { op: "msg", from: "a5", to: "p2", label: "Phase1b: no vote" },
        { op: "set", id: "p2", lines: ["new leader", "0: free?"] },
      ] },
    { say: "So `p2` thinks that entry 0 is free. It proposes a different command, `y`, for this entry.",
      do: [
        { op: "msg", from: "p2", to: "l1", label: "Phase2a⟨0, y⟩" },
        { op: "set", id: "p2", lines: ["new leader", "0:y"] },
      ] },
    { say: "The proxy leader asks every acceptor of the write quorum again.",
      do: [{ op: "msg", from: "l1", to: ["a1", "a4"], label: "Phase2a⟨0, y⟩" }] },
    { say: "The round of `p2` is higher, so `a1` and `a4` vote for `y`. Now `x` and `y` are both chosen in entry 0: this breaks the log.",
      do: [
        { op: "msg", from: "a1", to: "l1", label: "Phase2b⟨0, y⟩" },
        { op: "msg", from: "a4", to: "l1", label: "Phase2b⟨0, y⟩" },
        { op: "set", id: "a1", lines: ["0:y"] },
        { op: "set", id: "a4", lines: ["0:y"] },
        { op: "mark", id: "l1", state: "wrong" },
        { op: "set", id: "l1", lines: ["0:x chosen", "0:y chosen"] },
      ] },
  ],
};
export default scene;

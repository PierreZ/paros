// Section 3.2, "Decouple", paragraph 1: a read quorum and a write quorum must
// meet. The paper gives the rule and no run; this example is ours. The second
// leader uses a higher round, which the labels do not show.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A read quorum must meet each write quorum",
  grid: [3, 5],
  actors: [
    { id: "p1", kind: "leader", label: "p1", at: [2, 0] },
    { id: "l1", kind: "proxy-leader", label: "l1", at: [0, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [1, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [2, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [1, 2] },
    { id: "a4", kind: "acceptor", label: "a4", at: [2, 2] },
    { id: "p2", kind: "proposer", label: "p2", at: [0, 4] },
  ],
  groups: [
    { id: "bad", title: "write quorum", members: ["a1", "a2"] },
    { id: "read", title: "read quorum", members: ["a3", "a4"] },
    { id: "w0", title: "write quorum", members: ["a1", "a3"], hidden: true },
    { id: "w1", title: "write quorum", members: ["a2", "a4"], hidden: true },
  ],
  steps: [
    { say: "First, a wrong choice of quorums. The write quorum is `{a1, a2}` and the read quorum is `{a3, a4}`, so they share no acceptor.",
      do: [
        { op: "set", id: "p1", lines: ["leader"] },
      ] },
    { say: "The leader sends command `x`, for log entry 0, to the proxy leader.",
      do: [
        { op: "msg", from: "p1", to: "l1", label: "Phase2a⟨0, x⟩" },
      ] },
    { say: "Phase 2: the proxy leader asks every acceptor of the write quorum.",
      do: [
        { op: "msg", from: "l1", to: ["a1", "a2"], label: "Phase2a⟨0, x⟩" },
      ] },
    { say: "`a1` and `a2` vote for `x`. The write quorum is full, so `x` is chosen.",
      do: [
        { op: "msg", from: "a1", to: "l1", label: "Phase2b⟨0, x⟩" },
        { op: "msg", from: "a2", to: "l1", label: "Phase2b⟨0, x⟩" },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
        { op: "set", id: "a1", lines: ["0:x"] },
        { op: "set", id: "a2", lines: ["0:x"] },
        { op: "mark", id: "bad", state: "quorum" },
        { op: "mark", id: "l1", state: "chosen" },
        { op: "set", id: "l1", lines: ["0:x chosen"] },
      ] },
    { say: "The leader fails. `p2` is the new leader, and it runs Phase 1 on the read quorum.",
      do: [
        { op: "mark", id: "p1", state: "down" },
        { op: "set", id: "p1", lines: [] },
        { op: "set", id: "p2", lines: ["new leader"] },
        { op: "msg", from: "p2", to: ["a3", "a4"], label: "Phase1a" },
      ] },
    { say: "`a3` and `a4` never saw `x`. They answer: no vote.",
      do: [
        { op: "msg", from: "a3", to: "p2", label: "Phase1b: no vote" },
        { op: "msg", from: "a4", to: "p2", label: "Phase1b: no vote" },
        { op: "mark", id: "read", state: "quorum" },
        { op: "set", id: "p2", lines: ["new leader", "0: free?"] },
      ] },
    { say: "Now `p2` can get a different command, `y`, chosen in entry 0. Two commands in one log entry: this breaks the log.",
      do: [
        { op: "set", id: "p2", lines: ["new leader", "0:y"] },
        { op: "set", id: "l1", lines: ["0:x chosen", "and 0:y ?"] }, // v2: hot (the broken entry)
        { op: "mark", id: "l1", state: "idle" },
      ] },
    { say: "Again, with a right choice. The write quorum is `{a1, a3}` and the read quorum is `{a3, a4}`: they share `a3`.",
      do: [
        { op: "hide", id: "bad" },
        { op: "show", id: "w0" },
        { op: "mark", id: "read", state: "idle" },
        { op: "mark", id: "p1", state: "idle" },
        { op: "mark", id: "a1", state: "idle" },
        { op: "mark", id: "a2", state: "idle" },
        { op: "set", id: "a1", lines: [] },
        { op: "set", id: "a2", lines: [] },
        { op: "set", id: "a3", lines: ["in both"] },
        { op: "set", id: "l1", lines: [] },
        { op: "set", id: "p1", lines: ["leader"] },
        { op: "set", id: "p2", lines: [] },
      ] },
    { say: "The leader sends `x` as before. The proxy leader asks every acceptor of the write quorum.",
      do: [
        { op: "msg", from: "l1", to: ["a1", "a3"], label: "Phase2a⟨0, x⟩" },
      ] },
    { say: "`a1` and `a3` vote for `x`, so `x` is chosen. Then the leader fails.",
      do: [
        { op: "msg", from: "a1", to: "l1", label: "Phase2b⟨0, x⟩" },
        { op: "msg", from: "a3", to: "l1", label: "Phase2b⟨0, x⟩" },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
        { op: "set", id: "a1", lines: ["0:x"] },
        { op: "set", id: "a3", lines: ["0:x"] },
        { op: "mark", id: "w0", state: "quorum" },
        { op: "mark", id: "l1", state: "chosen" },
        { op: "set", id: "l1", lines: ["0:x chosen"] },
        { op: "mark", id: "p1", state: "down" },
        { op: "set", id: "p1", lines: [] },
      ] },
    { say: "`p2` runs Phase 1 on the same read quorum, `{a3, a4}`.",
      do: [
        { op: "set", id: "p2", lines: ["new leader"] },
        { op: "msg", from: "p2", to: ["a3", "a4"], label: "Phase1a" },
      ] },
    { say: "This time `a3` says: I voted for `x`. So `p2` knows that `x` is possibly chosen.",
      do: [
        { op: "msg", from: "a3", to: "p2", label: "Phase1b: 0:x" },
        { op: "msg", from: "a4", to: "p2", label: "Phase1b: no vote" },
        { op: "mark", id: "read", state: "quorum" },
        { op: "set", id: "p2", lines: ["new leader", "0:x"] },
      ] },
    { say: "`p2` proposes `x` again in entry 0. The log is safe.",
      do: [
        { op: "msg", from: "p2", to: "l1", label: "Phase2a⟨0, x⟩" },
      ] },
    { say: "A second write quorum, `{a2, a4}`, votes for `y` in entry 1. It shares no acceptor with `{a1, a3}`, and this is safe.",
      do: [
        { op: "hide", id: "read" },
        { op: "show", id: "w1" },
        { op: "msg", from: "a2", to: "l1", label: "Phase2b⟨1, y⟩" },
        { op: "msg", from: "a4", to: "l1", label: "Phase2b⟨1, y⟩" },
        { op: "mark", id: "a2", state: "voted" },
        { op: "mark", id: "a4", state: "voted" },
        { op: "set", id: "a2", lines: ["1:y"] },
        { op: "set", id: "a4", lines: ["1:y"] },
        { op: "mark", id: "w1", state: "quorum" },
        { op: "set", id: "l1", lines: ["0:x chosen", "1:y chosen"] },
      ] },
  ],
};
export default scene;

// The run of which-quorums-meet.ts again, with a read quorum that meets the
// write quorum. Then a second write quorum, that does not meet the first one.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A right choice: the two quorums share a4",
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
  steps: [
    { say: "The same 2 rows and 2 columns. The write quorum is still `{a1, a4}`, but the read quorum is now row 2, `{a4, a5}`: they share `a4`.",
      do: [
        { op: "set", id: "p1", lines: ["leader"] },
        { op: "lit", set: "write", ids: ["a1", "a4"], title: "write quorum" },
        { op: "lit", set: "read", ids: ["a4", "a5"], title: "read quorum" },
      ] },
    { say: "The leader sends `x` as before, and the proxy leader asks every acceptor of the write quorum.",
      do: [{ op: "msg", from: "p1", to: "l1", label: "Phase2a⟨0, x⟩" }] },
    { do: [{ op: "msg", from: "l1", to: ["a1", "a4"], label: "Phase2a⟨0, x⟩" }] },
    { say: "`a1` and `a4` vote for `x`, so `x` is chosen.",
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
    { say: "`p2` runs Phase 1, with its higher round, on the read quorum `{a4, a5}`.",
      do: [
        { op: "msg", from: "p2", to: ["a4", "a5"], label: "Phase1a" },
        { op: "set", id: "p2", lines: ["new leader"] },
      ] },
    { say: "The two `Phase1b` answers: this time `a4` says that it voted for `x`. So `p2` knows that `x` is possibly chosen.",
      do: [
        { op: "msg", from: "a4", to: "p2", label: "Phase1b: 0:x" },
        { op: "msg", from: "a5", to: "p2", label: "no vote" },
        { op: "set", id: "p2", lines: ["new leader", "0:x"] },
      ] },
    { say: "`p2` proposes `x` again in entry 0, not a different command.",
      do: [{ op: "msg", from: "p2", to: "l1", label: "Phase2a⟨0, x⟩" }] },
    { do: [{ op: "msg", from: "l1", to: ["a1", "a4"], label: "Phase2a⟨0, x⟩" }] },
    { say: "`a1` and `a4` vote for `x` again, in the new round. Entry 0 still has only `x`: the log is safe.",
      do: [
        { op: "msg", from: "a1", to: "l1", label: "Phase2b⟨0, x⟩" },
        { op: "msg", from: "a4", to: "l1", label: "Phase2b⟨0, x⟩" },
      ] },
    { say: "The next command, `y`, is for entry 1. It can use a second write quorum, `{a2, a5}`.",
      do: [
        { op: "msg", from: "p2", to: "l1", label: "Phase2a⟨1, y⟩" },
        { op: "set", id: "p2", lines: ["new leader", "0:x 1:y"] },
        { op: "lit", set: "second", ids: ["a2", "a5"], title: "second write quorum" },
      ] },
    { do: [{ op: "msg", from: "l1", to: ["a2", "a5"], label: "Phase2a⟨1, y⟩" }] },
    { say: "`y` is chosen. The two write quorums share no acceptor, and this is safe: each one meets the read quorum, in `a4` and in `a5`.",
      do: [
        { op: "msg", from: "a2", to: "l1", label: "Phase2b⟨1, y⟩" },
        { op: "msg", from: "a5", to: "l1", label: "Phase2b⟨1, y⟩" },
        { op: "mark", id: "a2", state: "voted" },
        { op: "mark", id: "a5", state: "voted" },
        { op: "set", id: "a2", lines: ["1:y"] },
        { op: "set", id: "a5", lines: ["1:y"] },
        { op: "set", id: "l1", lines: ["0:x chosen", "1:y chosen"] },
      ] },
  ],
};
export default scene;

// Appendix C with f = 1: one unanimous Phase 2 quorum {a1, a2}, Phase 1 quorums
// of one acceptor. Three endings of the round k = 1, seen by round i = 2.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Which values can round 1 choose?",
  grid: [3, 3],
  actors: [
    { id: "p", kind: "proposer", label: "round 2", at: [1, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [2, 2] },
  ],
  groups: [
    { id: "C", title: "round 1: both must vote", members: ["a1", "a2"] },
  ],
  steps: [
    { say: "Our example, ending A: `a1` voted for `x` in round 1. The vote of `a2` is not known.",
      do: [{ op: "set", id: "a1", lines: ["x in 1"] }, { op: "set", id: "a2", lines: ["?"] }, { op: "mark", id: "a1", state: "voted" }] },
    { say: "The proposer of round 2 asks both, and only `a1` answers in time. One acceptor is a Phase 1 quorum.",
      do: [{ op: "msg", from: "p", to: ["a1", "a2"], label: "Phase1A(2)" }] },
    { do: [{ op: "msg", from: "a1", to: "p", label: "Phase1B(2, 1, x)" }, { op: "lit", set: "q", ids: ["a1"], title: "Phase 1 quorum of round 2" }, { op: "set", id: "p", lines: ["k = 1", "V = {x}"] }] },
    { say: "A different value needs both votes, and `a1` gave its vote to `x`. So only `x` can be chosen in round 1.",
      do: [{ op: "set", id: "p", lines: ["V = {x}", "propose x"] }, { op: "lit", set: "v", ids: ["a1", "a2"], title: "Phase 2 quorum of round 1" }] },
    { say: "Ending B: `a1` voted for `x` and `a2` voted for `y`. Both answer.",
      do: [{ op: "lit", set: "q", ids: null }, { op: "lit", set: "v", ids: null }, { op: "set", id: "a2", lines: ["y in 1"] }, { op: "mark", id: "a2", state: "voted" }, { op: "set", id: "p", lines: [] }] },
    { do: [{ op: "msg", from: "a1", to: "p", label: "Phase1B(2, 1, x)" }, { op: "msg", from: "a2", to: "p", label: "Phase1B(2, 1, y)" }, { op: "set", id: "p", lines: ["k = 1", "V = {x, y}"] }] },
    { say: "No value has both votes, and an acceptor votes once in a round. Nothing can be chosen in round 1.",
      do: [{ op: "set", id: "p", lines: ["V = {x, y}", "propose any"] }] },
    { say: "Below round 1, the vote for `x` excludes all values but `x`. The vote for `y` excludes `x` too, so nothing is left.",
      do: [{ op: "set", id: "p", lines: ["round 0:", "nothing"] }] },
    { say: "Ending C: `a1` did not vote. It answers round 2, and it will not vote in round 1.",
      do: [{ op: "set", id: "a1", lines: ["no vote"] }, { op: "set", id: "a2", lines: ["?"] }, { op: "mark", id: "a1", state: "idle" }, { op: "mark", id: "a2", state: "idle" }, { op: "set", id: "p", lines: [] }] },
    { do: [{ op: "msg", from: "a1", to: "p", label: "Phase1B(2, -1, null)" }, { op: "lit", set: "q", ids: ["a1"], title: "Phase 1 quorum of round 2" }, { op: "set", id: "a1", lines: ["closed below 2"] }, { op: "set", id: "p", lines: ["k = -1"] }] },
    { say: "Each Phase 2 quorum of round 1 contains `a1`, so round 1 can never choose a value. Round 0 is closed in the same way, so the proposer is free.",
      do: [{ op: "set", id: "p", lines: ["k = -1", "propose any"] }, { op: "lit", set: "v", ids: ["a1", "a2"], title: "Phase 2 quorum of round 1" }] },
  ],
};
export default scene;

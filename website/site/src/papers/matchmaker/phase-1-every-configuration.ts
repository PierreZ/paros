// The example of section 3.2: H2 = {C0, C1}. The votes are our addition.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Round 2 must close C0 and C1",
  grid: [3, 4],
  actors: [
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 0] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 0] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 0] },
    { id: "p", kind: "proposer", label: "p1", at: [1, 1] },
    { id: "b1", kind: "acceptor", label: "b1", at: [0, 2] },
    { id: "b2", kind: "acceptor", label: "b2", at: [1, 2] },
    { id: "b3", kind: "acceptor", label: "b3", at: [2, 2] },
    { id: "d1", kind: "acceptor", label: "d1", at: [0, 3], hidden: true },
    { id: "d2", kind: "acceptor", label: "d2", at: [1, 3], hidden: true },
    { id: "d3", kind: "acceptor", label: "d3", at: [2, 3], hidden: true },
  ],
  groups: [
    { id: "C0", title: "round 0: C0", members: ["a1", "a2", "a3"] },
    { id: "C1", title: "round 1: C1", members: ["b1", "b2", "b3"] },
    { id: "C2", title: "round 2: C2", members: ["d1", "d2", "d3"], hidden: true },
  ],
  steps: [
    { say: "The example of section 3.2, with votes that we add. The matchmakers answered `H2 = {(0, C0), (1, C1)}`, and in round 1 `b1` and `b2` voted for `x`, so `C1` chose it.",
      do: [
        { op: "set", id: "b1", lines: ["x in 1"] },
        { op: "set", id: "b2", lines: ["x in 1"] },
        { op: "mark", id: "b1", state: "voted" },
        { op: "mark", id: "b2", state: "voted" },
        { op: "set", id: "p", lines: ["round 2"] },
      ] },
    { say: "The proposer sends Phase 1 to every acceptor of `C0` and of `C1`.",
      do: [
        { op: "msg", from: "p", to: ["a1", "a2", "a3", "b1", "b2", "b3"], label: "Phase1A(2)" },
      ] },
    { say: "All of `C0` and one acceptor of `C1` answer. None of them has a vote.",
      do: [
        { op: "msg", from: "a1", to: "p", label: "Phase1B(2, -1, null)" },
        { op: "msg", from: "a2", to: "p", label: "Phase1B(2, -1, null)" },
        { op: "msg", from: "a3", to: "p", label: "Phase1B(2, -1, null)" },
        { op: "msg", from: "b3", to: "p", label: "Phase1B(2, -1, null)" },
        { op: "mark", id: "C0", state: "quorum" },
        { op: "set", id: "p", lines: ["C0: quorum", "C1: 1 of 2"] },
      ] },
    { say: "Four of six is a majority of all the old acceptors. But `C1` has no quorum, so the proposer waits." },
    { say: "One more acceptor of `C1` answers, and it reports `x`.",
      do: [
        { op: "msg", from: "b2", to: "p", label: "Phase1B(2, 1, x)" },
        { op: "mark", id: "C1", state: "quorum" },
        { op: "set", id: "p", lines: ["C0: quorum", "C1: quorum"] },
      ] },
    { say: "Each old configuration has a quorum, so Phase 1 is complete. The largest vote round is `k = 1`, with the value `x`.",
      do: [
        { op: "set", id: "p", lines: ["k = 1", "x"] },
        { op: "show", id: ["C2", "d1", "d2", "d3"] },
        { op: "mark", id: "C2", state: "new" },
      ] },
    { say: "The proposer sends `x` to `C2`, the configuration that it selected before the matchmaking.",
      do: [
        { op: "msg", from: "p", to: ["d1", "d2", "d3"], label: "Phase2A(2, x)" },
        { op: "set", id: "d1", lines: ["x in 2"] },
        { op: "set", id: "d2", lines: ["x in 2"] },
        { op: "set", id: "d3", lines: ["x in 2"] },
        { op: "mark", id: "d1", state: "voted" },
        { op: "mark", id: "d2", state: "voted" },
        { op: "mark", id: "d3", state: "voted" },
      ] },
    { say: "A Phase 2 quorum of `C2` voted. The value is still `x`.",
      do: [
        { op: "msg", from: "d1", to: "p", label: "Phase2B(2)" },
        { op: "msg", from: "d2", to: "p", label: "Phase2B(2)" },
        { op: "mark", id: "C2", state: "chosen" },
      ] },
  ],
};
export default scene;

// Our example: a configuration of four acceptors in a grid of two rows and
// two columns.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A grid of four acceptors",
  grid: [3, 3],
  actors: [
    { id: "p1", kind: "proposer", label: "p1", at: [0, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [1, 0] },
    { id: "a2", kind: "acceptor", label: "a2", at: [2, 0] },
    { id: "a3", kind: "acceptor", label: "a3", at: [1, 1] },
    { id: "a4", kind: "acceptor", label: "a4", at: [2, 1] },
    { id: "p2", kind: "proposer", label: "p2", at: [2, 2] },
  ],
  groups: [
    { id: "R1", title: "in P1", members: ["a1", "a2"], hidden: true },
    { id: "R2", title: "in P1", members: ["a3", "a4"], hidden: true },
    { id: "K1", title: "in P2", members: ["a1", "a3"], hidden: true },
    { id: "K2", title: "in P2", members: ["a2", "a4"], hidden: true },
  ],
  steps: [
    { say: "Our example, not a figure of the paper. The set `A` of this configuration has four acceptors.",
      do: [
        { op: "set", id: "p1", lines: ["round 0"] },
        { op: "set", id: "p2", lines: ["round 1"] },
      ] },
    { say: "Each row is a Phase 1 quorum: `P1 = {{a1, a2}, {a3, a4}}`.",
      do: [
        { op: "show", id: ["R1", "R2"] },
      ] },
    { say: "Each column is a Phase 2 quorum: `P2 = {{a1, a3}, {a2, a4}}`. Every row meets every column.",
      do: [
        { op: "hide", id: ["R1", "R2"] },
        { op: "show", id: ["K1", "K2"] },
      ] },
    { say: "Phase 1 of round 0 found no vote; the drawing does not show it. Then `p1` sends its value to the first column.",
      do: [
        { op: "hide", id: "K2" },
        { op: "msg", from: "p1", to: ["a1", "a3"], label: "Phase2A(0, x)" },
        { op: "set", id: "a1", lines: ["x in 0"] },
        { op: "set", id: "a3", lines: ["x in 0"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
      ] },
    { say: "The full column voted, so `x` is chosen. Two of four acceptors are not a majority.",
      do: [
        { op: "msg", from: "a1", to: "p1", label: "Phase2B(0)" },
        { op: "msg", from: "a3", to: "p1", label: "Phase2B(0)" },
        { op: "mark", id: "K1", state: "chosen" },
        { op: "mark", id: "p1", state: "chosen" },
      ] },
    { say: "In round 1, `p2` asks the second row.",
      do: [
        { op: "hide", id: "K1" },
        { op: "lit", set: "p2", ids: ["a1", "a3"], title: "Phase 2 quorum of round 0" },
        { op: "lit", set: "p1", ids: ["a3", "a4"], title: "Phase 1 quorum of round 1" },
        { op: "msg", from: "p2", to: ["a3", "a4"], label: "Phase1A(1)" },
      ] },
    { say: "The acceptor `a4` has no vote.",
      do: [
        { op: "msg", from: "a4", to: "p2", label: "Phase1B(1, -1, null)" },
      ] },
    { say: "The row meets the column at `a3`, so `p2` learns of `x`.",
      do: [
        { op: "msg", from: "a3", to: "p2", label: "Phase1B(1, 0, x)" },
        { op: "set", id: "p2", lines: ["round 1", "must use x"] },
      ] },
  ],
};
export default scene;

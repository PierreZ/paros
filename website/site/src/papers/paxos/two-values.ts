// Section 2.2 of the paper, after the rule P1: with two values, one failure
// can hide the choice. Each acceptor accepts one proposal at most.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Two values and one failure",
  marks: { voted: "accepted" },
  grid: [5, 3],
  actors: [
    { id: "p1", kind: "proposer", label: "p1", at: [1, 0] },
    { id: "p2", kind: "proposer", label: "p2", at: [3, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
    { id: "a4", kind: "acceptor", label: "a4", at: [3, 1] },
    { id: "a5", kind: "acceptor", label: "a5", at: [4, 1] },
    { id: "l1", kind: "learner", label: "l1", at: [2, 2] }, 
  ],
  steps: [
    { say: "Now only two values are proposed, to five acceptors. An acceptor still accepts only one proposal.",
      do: [
        { op: "set", id: "p1", lines: ["wants X"] },
        { op: "set", id: "p2", lines: ["wants Y"] },
      ] },
    { say: "`X` arrives first at `a1`, `a2` and `a3`.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2", "a3"], label: "propose X" },
        { op: "set", id: "a1", lines: ["X"] },
        { op: "set", id: "a2", lines: ["X"] },
        { op: "set", id: "a3", lines: ["X"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
      ] },
    { say: "`Y` arrives first at `a4` and `a5`.",
      do: [
        { op: "msg", from: "p2", to: ["a4", "a5"], label: "propose Y" },
        { op: "set", id: "a4", lines: ["Y"] },
        { op: "set", id: "a5", lines: ["Y"] },
        { op: "mark", id: "a4", state: "voted" },
        { op: "mark", id: "a5", state: "voted" },
      ] },
    { say: "`X` has three of five, so `X` is chosen. The learner `l1` does not know it yet.",
      do: [
        { op: "mark", id: "a1", state: "chosen" },
        { op: "mark", id: "a2", state: "chosen" },
        { op: "mark", id: "a3", state: "chosen" },
      ] },
    { say: "`a3` stops.",
      do: [
        { op: "mark", id: "a3", state: "down" },
      ] },
    { say: "The learner hears from the four others. It counts two for `X` and two for `Y`.",
      do: [
        { op: "msg", from: "a1", to: "l1", label: "X" },
        { op: "msg", from: "a2", to: "l1", label: "X" },
        { op: "msg", from: "a4", to: "l1", label: "Y" },
        { op: "msg", from: "a5", to: "l1", label: "Y" },
        { op: "set", id: "l1", lines: ["X: 2", "Y: 2"] },
      ] },
    { say: "For the learner, `a3` accepted `X` or `Y`, or nothing. It cannot know which value is chosen.",
      do: [
        { op: "set", id: "l1", lines: ["X: 2", "Y: 2", "a3: ?"] },
      ] },
  ],
};
export default scene;

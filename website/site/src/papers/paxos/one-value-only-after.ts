// Section 2.2 of the paper: P2b puts the rule on the proposer. Phase 1 is not
// drawn. It is legal here: 1 asks a1 a2, 2 asks a2 a3 and must take X.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "After: P2b on the proposer",
  marks: { voted: "accepted" },
  grid: [3, 2],
  actors: [
    { id: "p1", kind: "proposer", label: "p1", at: [0, 0] },
    { id: "p2", kind: "proposer", label: "p2", at: [2, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
  ],
  steps: [
    { say: "The same start: `p1` issues `(1, X)`.",
      do: [
        { op: "set", id: "p1", lines: ["(1, X)"] },
      ] },
    { say: "`a1` and `a2` accept `(1, X)`, and `a3` receives nothing.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "(1, X)" },
        { op: "msg", from: "p1", to: "a3", label: "(1, X)", lost: true },
        { op: "set", id: "a1", lines: ["accepted", "(1, X)"] },
        { op: "set", id: "a2", lines: ["accepted", "(1, X)"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
      ] },
    { say: "`X` is chosen.",
      do: [
        { op: "mark", id: "a1", state: "chosen" },
        { op: "mark", id: "a2", state: "chosen" },
      ] },
    { say: "`p2` wants `Y`. The rule P2b stops it, because a chosen proposal has value `X`.",
      do: [
        { op: "set", id: "p2", lines: ["wants Y", "must use X"] },
      ] },
    { say: "`p2` issues `(2, X)`. The value is `X`, not `Y`.",
      do: [
        { op: "set", id: "p2", lines: ["(2, X)"] },
      ] },
    { say: "`a2` and `a3` accept it. For `a3` it is the first proposal, so the rules P1 and P2a are both true.",
      do: [
        { op: "msg", from: "p2", to: ["a2", "a3"], label: "(2, X)" },
        { op: "set", id: "a2", lines: ["accepted", "(2, X)"] },
        { op: "set", id: "a3", lines: ["accepted", "(2, X)"] },
        { op: "mark", id: "a3", state: "voted" },
      ] },
    { say: "Two proposals are chosen, and both have value `X`. The next pages show how `p2` can know `X`.",
      do: [
        { op: "mark", id: "a3", state: "chosen" },
      ] },
  ],
};
export default scene;

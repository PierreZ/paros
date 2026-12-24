// Section 2.2 of the paper: numbered proposals, and what "chosen" means. The
// reader does not know Phase 1 yet, so it is not drawn. It is legal here:
// 1 asks a1 a2, 2 asks a2 a3, 3 asks a1 a2 and must take Y from (2, Y).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A split, then a new number",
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
    { say: "Each proposal has a number and a value. `(1, X)` is number 1 with value `X`.",
      do: [
        { op: "set", id: "p1", lines: ["(1, X)"] },
        { op: "set", id: "p2", lines: ["(2, Y)"] },
      ] },
    { say: "Proposal `(1, X)` arrives only at `a1`, which accepts it.",
      do: [
        { op: "msg", from: "p1", to: "a1", label: "(1, X)" },
        { op: "msg", from: "p1", to: "a2", label: "(1, X)", lost: true },
        { op: "set", id: "a1", lines: ["accepted", "(1, X)"] },
        { op: "mark", id: "a1", state: "voted" },
      ] },
    { say: "Proposal `(2, Y)` arrives only at `a2`, which accepts it.",
      do: [
        { op: "msg", from: "p2", to: "a2", label: "(2, Y)" },
        { op: "msg", from: "p2", to: "a3", label: "(2, Y)", lost: true },
        { op: "set", id: "a2", lines: ["accepted", "(2, Y)"] },
        { op: "mark", id: "a2", state: "voted" },
      ] },
    { say: "`a3` stops. `X` and `Y` have one acceptor each, and one of three is not a majority.",
      do: [
        { op: "mark", id: "a3", state: "down" },
      ] },
    { say: "With one proposal for each acceptor, the choice is blocked while `a3` is down. With numbers, a proposer can try again.",
      do: [
        { op: "set", id: "p2", lines: ["(3, Y)"] },
      ] },
    { say: "Proposal `(3, Y)` arrives at `a1` and `a2`. `a1` accepts a second proposal, with another value.",
      do: [
        { op: "msg", from: "p2", to: ["a1", "a2"], label: "(3, Y)" },
        { op: "set", id: "a1", lines: ["accepted", "(3, Y)"] },
        { op: "set", id: "a2", lines: ["accepted", "(3, Y)"] },
      ] },
    { say: "A majority accepted the single proposal `(3, Y)`. `Y` is chosen.",
      do: [
        { op: "mark", id: "a1", state: "chosen" },
        { op: "mark", id: "a2", state: "chosen" },
      ] },
  ],
};
export default scene;

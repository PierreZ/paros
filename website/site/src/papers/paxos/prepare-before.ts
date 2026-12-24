// Section 2.2 of the paper: why the proposer cannot only ask about the past.
// This scene breaks P2c on purpose: there is no promise, and two values are chosen.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Before: ask, with no promise",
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
    { say: "This scene is wrong on purpose: there is no promise. `p1` issued `(1, X)`, but its messages are slow.",
      do: [
        { op: "set", id: "p1", lines: ["issued (1, X)"] },
        { op: "set", id: "p2", lines: ["number 2", "wants Y"] },
      ] },
    { say: "`p2` asks a majority what they accepted.",
      do: [
        { op: "msg", from: "p2", to: ["a2", "a3"], label: "accepted?" },
      ] },
    { say: "They accepted nothing. `p2` thinks that it can use any value.",
      do: [
        { op: "msg", from: "a2", to: "p2", label: "nothing" },
        { op: "msg", from: "a3", to: "p2", label: "nothing" },
        { op: "set", id: "p2", lines: ["(2, Y)"] },
      ] },
    { say: "Now the slow messages arrive. `a1` and `a2` accept `(1, X)`.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "accept (1, X)" },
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
    { say: "`p2` issues `(2, Y)`. `a2` and `a3` accept it.",
      do: [
        { op: "msg", from: "p2", to: ["a2", "a3"], label: "accept (2, Y)" },
        { op: "set", id: "a2", lines: ["accepted", "(2, Y)"] },
        { op: "set", id: "a3", lines: ["accepted", "(2, Y)"] },
        { op: "mark", id: "a3", state: "voted" },
      ] },
    { say: "`Y` is chosen too. Two values are chosen, and safety is broken.",
      do: [
        { op: "mark", id: "a3", state: "chosen" },
      ] },
  ],
};
export default scene;

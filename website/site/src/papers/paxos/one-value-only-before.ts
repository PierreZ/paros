// Section 2.2 of the paper: the conflict of P1 and P2a. a3 is the acceptor c of
// the paper. This scene breaks P2a on purpose.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Before: P1 breaks P2a",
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
    { say: "This scene breaks the rule P2a on purpose. The acceptors follow the rule P1, and the proposer `p2` sleeps.",
      do: [
        { op: "set", id: "p1", lines: ["(1, X)"] },
        { op: "set", id: "p2", lines: ["sleeps"] },
      ] },
    { say: "`a1` and `a2` accept `(1, X)`. The message to `a3` is lost.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "(1, X)" },
        { op: "msg", from: "p1", to: "a3", label: "(1, X)", lost: true },
        { op: "set", id: "a1", lines: ["accepted", "(1, X)"] },
        { op: "set", id: "a2", lines: ["accepted", "(1, X)"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
      ] },
    { say: "`X` is chosen. `a3` has received nothing.",
      do: [
        { op: "mark", id: "a1", state: "chosen" },
        { op: "mark", id: "a2", state: "chosen" },
      ] },
    { say: "`p2` wakes up. It knows nothing of `X`, and it issues `(2, Y)`.",
      do: [
        { op: "set", id: "p2", lines: ["(2, Y)"] },
      ] },
    { say: "This is the first proposal that `a3` receives. The rule P1 says that it must accept.",
      do: [
        { op: "msg", from: "p2", to: "a3", label: "(2, Y)" },
        { op: "set", id: "a3", lines: ["accepted", "(2, Y)"] },
        { op: "mark", id: "a3", state: "voted" },
      ] },
    { say: "The rule P2a is broken. Number 2 is higher than 1, and its value is not `X`.",
      do: [
        { op: "set", id: "a3", lines: ["accepted", "(2, Y)", "breaks P2a"] },
      ] },
  ],
};
export default scene;

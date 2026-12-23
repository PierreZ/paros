// Section 2.2 of the paper: the prepare request and its promise, with the same
// slow messages. a1 and a2 promised number 1 before the scene starts.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "After: ask for a promise",
  marks: { voted: "accepted", quorum: "majority" },
  grid: [3, 2],
  actors: [
    { id: "p1", kind: "proposer", label: "p1", at: [0, 0] },
    { id: "p2", kind: "proposer", label: "p2", at: [2, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
  ],
  steps: [
    { say: "`a1` and `a2` promised number 1. `p1` issued `(1, X)`, and its messages are slow again.",
      do: [
        { op: "set", id: "p1", lines: ["issued (1, X)"] },
        { op: "set", id: "p2", lines: ["number 2", "wants Y"] },
        { op: "set", id: "a1", lines: ["promised 1"] },
        { op: "set", id: "a2", lines: ["promised 1"] },
      ] },
    { say: "`p2` sends a prepare request with number 2 to a majority. Each one promises to accept nothing below 2.",
      do: [
        { op: "msg", from: "p2", to: ["a2", "a3"], label: "prepare 2" },
        { op: "set", id: "a2", lines: ["promised 2"] },
        { op: "set", id: "a3", lines: ["promised 2"] },
      ] },
    { say: "Each answer has the promise, and reports that the acceptor accepted nothing.",
      do: [
        { op: "msg", from: "a2", to: "p2", label: "promise 2, none" },
        { op: "msg", from: "a3", to: "p2", label: "promise 2, none" },
      ] },
    { say: "A majority promised, and reported no proposal. `p2` can use `Y`.",
      do: [
        { op: "mark", id: "a2", state: "quorum" },
        { op: "mark", id: "a3", state: "quorum" },
        { op: "set", id: "p2", lines: ["(2, Y)"] },
      ] },
    { say: "The slow messages arrive. `a1` accepts `(1, X)`, because it promised only number 1.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "accept (1, X)" },
        { op: "set", id: "a1", lines: ["promised 1", "accepted", "(1, X)"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "idle" },
        { op: "mark", id: "a3", state: "idle" },
      ] },
    { say: "`a2` keeps its promise: 1 is below 2, so it does not accept `(1, X)`. Proposal 1 cannot be chosen now.",
      do: [
        { op: "set", id: "a2", lines: ["promised 2", "refuses (1, X)"] },
      ] },
    { say: "`p2` sends accept requests for `(2, Y)`. `a2` and `a3` accept.",
      do: [
        { op: "msg", from: "p2", to: ["a2", "a3"], label: "accept (2, Y)" },
        { op: "set", id: "a2", lines: ["promised 2", "accepted", "(2, Y)"] },
        { op: "set", id: "a3", lines: ["promised 2", "accepted", "(2, Y)"] },
        { op: "mark", id: "a2", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
      ] },
    { say: "`Y` is chosen, and only `Y`.",
      do: [
        { op: "mark", id: "a2", state: "chosen" },
        { op: "mark", id: "a3", state: "chosen" },
      ] },
  ],
};
export default scene;

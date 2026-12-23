// Section 2.2 of the paper, first paragraph: one acceptor chooses the first
// value that it receives, then it stops.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "One acceptor, and one failure",
  grid: [3, 3],
  actors: [
    { id: "p1", kind: "proposer", label: "p1", at: [0, 0] },
    { id: "p2", kind: "proposer", label: "p2", at: [2, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [1, 1] },
    { id: "l1", kind: "learner", label: "l1", at: [1, 2] }, 
  ],
  steps: [
    { say: "There is one acceptor, `a1`. It chooses the first value that it receives.",
      do: [
        { op: "set", id: "p1", lines: ["wants X"] },
        { op: "set", id: "p2", lines: ["wants Y"] },
      ] },
    { say: "`X` arrives first, so `X` is chosen.",
      do: [
        { op: "msg", from: "p1", to: "a1", label: "propose X" },
        { op: "set", id: "a1", lines: ["chose X"] },
        { op: "mark", id: "a1", state: "chosen" },
      ] },
    { say: "`Y` arrives second. The acceptor keeps `X`.",
      do: [
        { op: "msg", from: "p2", to: "a1", label: "propose Y" },
      ] },
    { say: "The acceptor stops before it tells the learner.",
      do: [
        { op: "mark", id: "a1", state: "down" },
      ] },
    { say: "The learner `l1` asks for the value. Nobody answers.",
      do: [
        { op: "msg", from: "l1", to: "a1", label: "which value?", lost: true },
        { op: "set", id: "l1", lines: ["no answer"] },
      ] },
    { say: "A proposer tries again. Without the acceptor, no progress is possible: one failure stops everything.",
      do: [
        { op: "msg", from: "p2", to: "a1", label: "propose Y", lost: true },
        { op: "set", id: "p2", lines: ["wants Y", "no answer"] },
      ] },
  ],
};
export default scene;

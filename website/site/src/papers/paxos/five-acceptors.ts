// Section 2.2 of the paper, second paragraph: two majorities of five acceptors
// have an acceptor in common. An acceptor accepts at most one value here.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Five acceptors, and two majorities",
  marks: { voted: "accepted" },
  grid: [5, 2],
  actors: [
    { id: "p1", kind: "proposer", label: "p1", at: [1, 0] },
    { id: "p2", kind: "proposer", label: "p2", at: [3, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
    { id: "a4", kind: "acceptor", label: "a4", at: [3, 1] },
    { id: "a5", kind: "acceptor", label: "a5", at: [4, 1] },
  ],
  steps: [
    { say: "Now there are five acceptors, and three of them are a majority. Here, an acceptor accepts at most one value.",
      do: [
        { op: "set", id: "p1", lines: ["wants X"] },
        { op: "set", id: "p2", lines: ["wants Y"] },
      ] },
    { say: "`p1` sends `X` to three acceptors. Each one accepts it.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2", "a3"], label: "propose X" },
        { op: "set", id: "a1", lines: ["X"] },
        { op: "set", id: "a2", lines: ["X"] },
        { op: "set", id: "a3", lines: ["X"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
      ] },
    { say: "A majority accepted `X`, so `X` is chosen.",
      do: [
        { op: "mark", id: "a1", state: "chosen" },
        { op: "mark", id: "a2", state: "chosen" },
        { op: "mark", id: "a3", state: "chosen" },
      ] },
    { say: "`a1` stops. Four acceptors still work, and three are enough.",
      do: [
        { op: "mark", id: "a1", state: "down" },
      ] },
    { say: "`p2` sends `Y` to another majority: `a3`, `a4` and `a5`. Only `a4` and `a5` accept it.",
      do: [
        { op: "msg", from: "p2", to: ["a3", "a4", "a5"], label: "propose Y" },
        { op: "set", id: "a4", lines: ["Y"] },
        { op: "set", id: "a5", lines: ["Y"] },
        { op: "mark", id: "a4", state: "voted" },
        { op: "mark", id: "a5", state: "voted" },
      ] },
    { say: "`a3` is in both majorities. It accepted `X`, so it does not accept `Y`.",
      do: [
        { op: "set", id: "a3", lines: ["X", "not Y"] },
      ] },
    { say: "Only two of five acceptors accepted `Y`. That is not a majority, so `Y` is not chosen.",
      do: [
        { op: "set", id: "p2", lines: ["Y: 2/5"] },
      ] },
  ],
};
export default scene;

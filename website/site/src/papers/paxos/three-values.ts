// Section 2.2 of the paper, after the rule P1: three proposals at the same
// time. Each acceptor accepts one proposal at most.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Three values, no majority",
  marks: { voted: "accepted" },
  grid: [3, 2],
  actors: [
    { id: "p1", kind: "proposer", label: "p1", at: [0, 0] },
    { id: "p2", kind: "proposer", label: "p2", at: [1, 0] },
    { id: "p3", kind: "proposer", label: "p3", at: [2, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
  ],
  steps: [
    { say: "Three proposers want three different values. Here, an acceptor accepts only one proposal.",
      do: [
        { op: "set", id: "p1", lines: ["wants X"] },
        { op: "set", id: "p2", lines: ["wants Y"] },
        { op: "set", id: "p3", lines: ["wants Z"] },
      ] },
    { say: "They propose at about the same time. A different proposal arrives first at each acceptor.",
      do: [
        { op: "msg", from: "p1", to: "a1", label: "propose X" },
        { op: "msg", from: "p2", to: "a2", label: "propose Y" },
        { op: "msg", from: "p3", to: "a3", label: "propose Z" },
      ] },
    { say: "The rule P1 says that each acceptor must accept its first proposal.",
      do: [
        { op: "set", id: "a1", lines: ["accepted X"] },
        { op: "set", id: "a2", lines: ["accepted Y"] },
        { op: "set", id: "a3", lines: ["accepted Z"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
      ] },
    { say: "The proposer `p1` also asks the other two acceptors. Each one already accepted a value, so nothing changes.",
      do: [
        { op: "msg", from: "p1", to: ["a2", "a3"], label: "propose X" },
      ] },
    { say: "Each acceptor accepted a value, but no value has two of three.",
      do: [
        { op: "set", id: "p1", lines: ["X: 1 of 3"] },
        { op: "set", id: "p2", lines: ["Y: 1 of 3"] },
        { op: "set", id: "p3", lines: ["Z: 1 of 3"] },
      ] },
    { say: "If an acceptor accepts only one proposal, nothing can be chosen now. The choice is blocked with no end.",
      do: [
        { op: "set", id: "a1", lines: ["accepted X", "blocked"] },
        { op: "set", id: "a2", lines: ["accepted Y", "blocked"] },
        { op: "set", id: "a3", lines: ["accepted Z", "blocked"] },
      ] },
  ],
};
export default scene;

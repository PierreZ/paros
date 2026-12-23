// Sections 1 and 2.1 of the paper: the roles, the network and the failures,
// before any rule. No proposal has a number yet.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The roles and the network",
  marks: { voted: "accepted" },
  grid: [3, 3],
  actors: [
    { id: "p1", kind: "proposer", label: "p1", at: [0, 0] },
    { id: "p2", kind: "proposer", label: "p2", at: [2, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1], hidden: true },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1], hidden: true },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1], hidden: true },
    { id: "l1", kind: "learner", label: "l1", at: [1, 2], hidden: true }, 
  ],
  steps: [
    { say: "Proposers propose values. Here, `p1` wants `X` and `p2` wants `Y`.",
      do: [
        { op: "set", id: "p1", lines: ["wants X"] },
        { op: "set", id: "p2", lines: ["wants Y"] },
      ] },
    { say: "Acceptors choose one of the proposed values. Here there are three: `a1`, `a2` and `a3`.",
      do: [
        { op: "show", id: ["a1", "a2", "a3"] },
      ] },
    { say: "A learner, `l1`, finds out which value is chosen.",
      do: [
        { op: "show", id: "l1" },
      ] },
    { say: "A message can be lost. The proposal of `Y` never arrives.",
      do: [
        { op: "msg", from: "p2", to: "a2", label: "propose Y", lost: true },
      ] },
    { say: "The proposal of `X` arrives at each acceptor, and each one accepts it.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2", "a3"], label: "propose X" },
        { op: "set", id: "a1", lines: ["accepted X"] },
        { op: "set", id: "a2", lines: ["accepted X"] },
        { op: "set", id: "a3", lines: ["accepted X"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
      ] },
    { say: "A message can arrive twice. The second copy changes nothing.",
      do: [
        { op: "msg", from: "p1", to: "a3", label: "propose X" },
      ] },
    { say: "`X` is chosen. No other value can be chosen after this.",
      do: [
        { op: "mark", id: "a1", state: "chosen" },
        { op: "mark", id: "a2", state: "chosen" },
        { op: "mark", id: "a3", state: "chosen" },
      ] },
    { say: "An agent can stop. Here, `a1` stops.",
      do: [
        { op: "mark", id: "a1", state: "down" },
      ] },
    { say: "An agent can restart. After its restart, `a1` must still know that it accepted `X`.",
      do: [
        { op: "mark", id: "a1", state: "chosen" },
        { op: "set", id: "a1", lines: ["accepted X", "(kept)"] },
      ] },
    { say: "The learner learns `X`. It can never learn `Y`, because `Y` is not chosen.",
      do: [
        { op: "msg", from: "a1", to: "l1", label: "accepted X" },
        { op: "msg", from: "a2", to: "l1", label: "accepted X" },
        { op: "msg", from: "a3", to: "l1", label: "accepted X" },
        { op: "set", id: "l1", lines: ["learned X"] },
        { op: "mark", id: "l1", state: "chosen" },
      ] },
  ],
};
export default scene;

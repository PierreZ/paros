// Paxos Made Simple, section 2.3: every acceptor tells every learner, one
// distinguished learner, or a set of them.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Three ways to tell the learners",
  grid: [3, 2],
  actors: [
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 0] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 0] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 0] },
    { id: "l1", kind: "learner", label: "l1", at: [0, 1] }, 
    { id: "l2", kind: "learner", label: "l2", at: [1, 1] }, 
    { id: "l3", kind: "learner", label: "l3", at: [2, 1] }, 
  ],
  steps: [
    { say: "The three acceptors accepted `(1, X)`. `X` is chosen, but no learner knows it.",
      do: [
        { op: "set", id: "a1", lines: ["accepted (1,\u00a0X)"] },
        { op: "set", id: "a2", lines: ["accepted (1,\u00a0X)"] },
        { op: "set", id: "a3", lines: ["accepted (1,\u00a0X)"] },
        { op: "mark", id: "a1", state: "chosen" },
        { op: "mark", id: "a2", state: "chosen" },
        { op: "mark", id: "a3", state: "chosen" },
      ] },
    { say: "First way. Every acceptor tells every learner, in nine messages.",
      do: [
        { op: "msg", from: "a1", to: ["l1", "l2", "l3"], label: "(1, X)" },
        { op: "msg", from: "a2", to: ["l1", "l2", "l3"], label: "(1, X)" },
        { op: "msg", from: "a3", to: ["l1", "l2", "l3"], label: "(1, X)" },
        { op: "set", id: "l1", lines: ["learned X"] },
        { op: "set", id: "l2", lines: ["learned X"] },
        { op: "set", id: "l3", lines: ["learned X"] },
      ] },
    { say: "Second way, from the start: the learners know nothing again. `l1` is the distinguished learner.",
      do: [
        { op: "set", id: "l1", lines: ["distinguished"] },
        { op: "set", id: "l2", lines: [] },
        { op: "set", id: "l3", lines: [] },
      ] },
    { say: "Only `l1` hears from the acceptors.",
      do: [
        { op: "msg", from: "a1", to: "l1", label: "(1, X)" },
        { op: "msg", from: "a2", to: "l1", label: "(1, X)" },
        { op: "msg", from: "a3", to: "l1", label: "(1, X)" },
        { op: "set", id: "l1", lines: ["distinguished", "learned X"] },
      ] },
    { say: "`l1` then tells the others. There are only five messages, but one more round.",
      do: [
        { op: "msg", from: "l1", to: ["l2", "l3"], label: "X is chosen" },
        { op: "set", id: "l2", lines: ["learned X"] },
        { op: "set", id: "l3", lines: ["learned X"] },
      ] },
    { say: "The same way again, but `l1` stops before it tells the others. They learn nothing.",
      do: [
        { op: "set", id: "l1", lines: ["distinguished"] },
        { op: "set", id: "l2", lines: ["waits"] },
        { op: "set", id: "l3", lines: ["waits"] },
        { op: "mark", id: "l1", state: "down" },
      ] },
    { say: "Third way, from the start. `l1` and `l2` are both distinguished.",
      do: [
        { op: "mark", id: "l1", state: "idle" },
        { op: "set", id: "l2", lines: ["distinguished"] },
        { op: "set", id: "l3", lines: [] },
      ] },
    { say: "The acceptors tell both, in six messages.",
      do: [
        { op: "msg", from: "a1", to: ["l1", "l2"], label: "(1, X)" },
        { op: "msg", from: "a2", to: ["l1", "l2"], label: "(1, X)" },
        { op: "msg", from: "a3", to: ["l1", "l2"], label: "(1, X)" },
        { op: "set", id: "l1", lines: ["distinguished", "learned X"] },
        { op: "set", id: "l2", lines: ["distinguished", "learned X"] },
      ] },
    { say: "`l1` stops.",
      do: [{ op: "mark", id: "l1", state: "down" }] },
    { say: "`l2` still tells `l3`.",
      do: [
        { op: "msg", from: "l2", to: "l3", label: "X is chosen" },
        { op: "set", id: "l3", lines: ["learned X"] },
      ] },
  ],
};
export default scene;

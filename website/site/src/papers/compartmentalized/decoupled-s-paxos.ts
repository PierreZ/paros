// Figure 26 of the paper (f = 1). The dashed messages are the thin ones of the
// figure. The lost message to st1, and the names of the two messages of
// the fetch, are ours: the paper gives the rule only (section 7.2). The paper names
// the disseminators d and the stabilizers s; in this part d is an unbatcher.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "S-Paxos with a machine for each role",
  grid: [4, 4],
  actors: [
    { id: "a1", kind: "acceptor", label: "a1", at: [1, 0] },
    { id: "a2", kind: "acceptor", label: "a2", at: [2, 0] },
    { id: "a3", kind: "acceptor", label: "a3", at: [3, 0] },
    { id: "ds1", kind: "disseminator", label: "ds1", at: [0, 1] },
    { id: "ds2", kind: "disseminator", label: "ds2", at: [1, 1] },
    { id: "p1", kind: "leader", label: "p1", at: [2, 1] },
    { id: "p2", kind: "proposer", label: "p2", at: [3, 1] },
    { id: "st1", kind: "stabilizer", label: "st1", at: [0, 2] },
    { id: "st2", kind: "stabilizer", label: "st2", at: [1, 2] },
    { id: "st3", kind: "stabilizer", label: "st3", at: [2, 2] },
    { id: "c1", kind: "client", label: "c1", at: [3, 2] },
    { id: "r1", kind: "replica", label: "r1", at: [0, 3] },
    { id: "r2", kind: "replica", label: "r2", at: [1, 3] },
  ],
  groups: [
    { id: "A", title: "acceptors", members: ["a1", "a2", "a3"] },
    { id: "D", title: "disseminators", members: ["ds1", "ds2"] },
    { id: "P", title: "proposers", members: ["p1", "p2"] },
    { id: "S", title: "stabilizers", members: ["st1", "st2", "st3"] },
    { id: "R", title: "replicas", members: ["r1", "r2"] },
  ],
  paths: ["with the command", "no command: an id or a result"],
  steps: [
    { say: "Each role has its own machines. A solid line carries the command, and a dashed line does not.",
      do: [{ op: "set", id: "p1", lines: ["leader"] }] },
    { say: "The client sends `x` to any disseminator.",
      do: [
        { op: "msg", from: "c1", to: "ds1", label: "x" },
        { op: "set", id: "ds1", lines: ["x"] },
      ] },
    { say: "Disseminator `ds1` gives `x` an id, and sends both to the stabilizers. In this example, the message to `st1` is lost.",
      do: [
        { op: "msg", from: "ds1", to: "st1", label: "x, id", lost: true },
        { op: "msg", from: "ds1", to: ["st2", "st3"], label: "x, id" },
        { op: "set", id: "ds1", lines: ["id → x"] },
        { op: "set", id: "st2", lines: ["id → x"] },
        { op: "set", id: "st3", lines: ["id → x"] },
      ] },
    { say: "Two stabilizers acknowledge the id. That is a majority, which is sufficient.",
      do: [
        { op: "msg", from: "st2", to: "ds1", label: "ack(id)", dashed: true },
        { op: "msg", from: "st3", to: "ds1", label: "ack(id)", dashed: true },
        { op: "lit", set: "majority", ids: ["st2", "st3"], title: "a majority has x" },
        { op: "set", id: "ds1", lines: ["id → x", "stable"] },
      ] },
    { say: "Disseminator `ds1` sends the id to the leader. The command stays behind.",
      do: [
        { op: "msg", from: "ds1", to: "p1", label: "id", dashed: true },
        { op: "set", id: "p1", lines: ["leader", "i: id"] },
      ] },
    { say: "The leader sends `Phase2a` with the id.",
      do: [{ op: "msg", from: "p1", to: ["a2", "a3"], label: "Phase2a⟨i, id⟩", dashed: true }] },
    { say: "The acceptors vote: the id is chosen.",
      do: [
        { op: "msg", from: "a2", to: "p1", label: "Phase2b⟨i, id⟩", dashed: true },
        { op: "msg", from: "a3", to: "p1", label: "Phase2b⟨i, id⟩", dashed: true },
        { op: "mark", id: "a2", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
        { op: "mark", id: "p1", state: "chosen" },
      ] },
    { say: "The leader tells one stabilizer. Here it is `st1`, which does not have `x`.",
      do: [
        { op: "msg", from: "p1", to: "st1", label: "chosen⟨i, id⟩", dashed: true },
        { op: "lit", set: "majority", ids: null },
        { op: "set", id: "st1", lines: ["i: id", "no x"] },
      ] },
    { say: "Stabilizer `st1` asks the other stabilizers for the command of this id.",
      do: [{ op: "msg", from: "st1", to: ["st2", "st3"], label: "fetch(id)", dashed: true }] },
    { say: "They send it. Now `st1` has `x` too.",
      do: [
        { op: "msg", from: "st2", to: "st1", label: "x, id" },
        { op: "msg", from: "st3", to: "st1", label: "x, id" },
        { op: "set", id: "st1", lines: ["id → x", "i: id"] },
      ] },
    { say: "Stabilizer `st1` tells the replicas that `x` is chosen, and they execute it.",
      do: [
        { op: "msg", from: "st1", to: ["r1", "r2"], label: "chosen⟨i, x⟩" },
        { op: "set", id: "r1", lines: ["executed x"] },
        { op: "set", id: "r2", lines: ["executed x"] },
      ] },
    { say: "One replica answers the client. No message to or from the leader had `x` in it.",
      do: [
        { op: "msg", from: "r2", to: "c1", label: "result of x", dashed: true },
        { op: "set", id: "p1", lines: ["ids only"] },
      ] },
  ],
};
export default scene;

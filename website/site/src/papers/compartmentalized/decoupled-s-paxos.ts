// Figure 26 of the paper (f = 1). The dashed messages are the thin ones of the
// figure. The lost message to s1, and the names of the two messages of
// the fetch, are ours: the paper gives the rule only (section 7.2).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "S-Paxos with a machine for each role",
  grid: [4, 4],
  actors: [
    { id: "a1", kind: "acceptor", label: "a1", at: [1, 0] },
    { id: "a2", kind: "acceptor", label: "a2", at: [2, 0] },
    { id: "a3", kind: "acceptor", label: "a3", at: [3, 0] },
    { id: "d1", kind: "disseminator", label: "d1", at: [0, 1] },
    { id: "d2", kind: "disseminator", label: "d2", at: [1, 1] },
    { id: "p1", kind: "leader", label: "p1", at: [2, 1] },
    { id: "p2", kind: "proposer", label: "p2", at: [3, 1] },
    { id: "s1", kind: "stabilizer", label: "s1", at: [0, 2] },
    { id: "s2", kind: "stabilizer", label: "s2", at: [1, 2] },
    { id: "s3", kind: "stabilizer", label: "s3", at: [2, 2] },
    { id: "c3", kind: "client", label: "c3", at: [3, 2] },
    { id: "r1", kind: "replica", label: "r1", at: [0, 3] },
    { id: "r2", kind: "replica", label: "r2", at: [1, 3] },
  ],
  groups: [
    { id: "A", title: "acceptors", members: ["a1", "a2", "a3"] },
    { id: "D", title: "disseminators", members: ["d1", "d2"] },
    { id: "P", title: "proposers", members: ["p1", "p2"] },
    { id: "S", title: "stabilizers", members: ["s1", "s2", "s3"] },
    { id: "R", title: "replicas", members: ["r1", "r2"] },
  ],
  paths: ["with the command", "no command: an id or a result"],
  steps: [
    { say: "Each role has its own machines. A solid line carries the command, and a dashed line does not.",
      do: [{ op: "set", id: "p1", lines: ["leader"] }] },
    { say: "The client sends `x` to any disseminator.",
      do: [
        { op: "msg", from: "c3", to: "d1", label: "x" },
        { op: "set", id: "d1", lines: ["x"] },
      ] },
    { say: "Disseminator `d1` gives `x` an id, and sends both to the stabilizers. In this example, the message to `s1` is lost.",
      do: [
        { op: "msg", from: "d1", to: "s1", label: "x, id", lost: true },
        { op: "msg", from: "d1", to: ["s2", "s3"], label: "x, id" },
        { op: "set", id: "d1", lines: ["id → x"] },
        { op: "set", id: "s2", lines: ["id → x"] },
        { op: "set", id: "s3", lines: ["id → x"] },
      ] },
    { say: "Two stabilizers acknowledge the id. That is a majority, which is sufficient.",
      do: [
        { op: "msg", from: "s2", to: "d1", label: "ack(id)", dashed: true },
        { op: "msg", from: "s3", to: "d1", label: "ack(id)", dashed: true },
        { op: "lit", set: "majority", ids: ["s2", "s3"], title: "a majority has x" },
        { op: "set", id: "d1", lines: ["id → x", "stable"] },
      ] },
    { say: "Disseminator `d1` sends the id to the leader. The command stays behind.",
      do: [
        { op: "msg", from: "d1", to: "p1", label: "id", dashed: true },
        { op: "set", id: "p1", lines: ["leader", "i: id"] },
      ] },
    { say: "The leader sends Phase 2a with the id.",
      do: [{ op: "msg", from: "p1", to: ["a2", "a3"], label: "Phase2a⟨i, id⟩", dashed: true }] },
    { say: "The acceptors vote: the id is chosen.",
      do: [
        { op: "msg", from: "a2", to: "p1", label: "Phase2b⟨i, id⟩", dashed: true },
        { op: "msg", from: "a3", to: "p1", label: "Phase2b⟨i, id⟩", dashed: true },
        { op: "mark", id: "a2", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
        { op: "mark", id: "p1", state: "chosen" },
      ] },
    { say: "The leader tells one stabilizer. Here it is `s1`, which does not have `x`.",
      do: [
        { op: "msg", from: "p1", to: "s1", label: "chosen⟨i, id⟩", dashed: true },
        { op: "lit", set: "majority", ids: null },
        { op: "set", id: "s1", lines: ["i: id", "no x"] },
      ] },
    { say: "Stabilizer `s1` asks the other stabilizers for the command of this id.",
      do: [{ op: "msg", from: "s1", to: ["s2", "s3"], label: "fetch(id)", dashed: true }] },
    { say: "They send it. Now `s1` has `x` too.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "x, id" },
        { op: "msg", from: "s3", to: "s1", label: "x, id" },
        { op: "set", id: "s1", lines: ["id → x", "i: id"] },
      ] },
    { say: "Stabilizer `s1` tells the replicas that `x` is chosen, and they execute it.",
      do: [
        { op: "msg", from: "s1", to: ["r1", "r2"], label: "chosen⟨i, x⟩" },
        { op: "set", id: "r1", lines: ["did x"] },
        { op: "set", id: "r2", lines: ["did x"] },
      ] },
    { say: "One replica answers the client. No message to or from the leader had `x` in it.",
      do: [
        { op: "msg", from: "r2", to: "c3", label: "result of x", dashed: true },
        { op: "set", id: "p1", lines: ["ids only"] },
      ] },
  ],
};
export default scene;

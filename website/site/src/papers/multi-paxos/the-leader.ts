// Paxos Made Simple, section 3, paragraph 4, with sections 2.3 to 2.5: the leader
// is the distinguished proposer and the distinguished learner.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The leader gives each command its place",
  marks: { quorum: "majority" },
  grid: [3, 3],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "c2", kind: "client", label: "c2", at: [2, 0] },
    { id: "B", kind: "server", label: "B", at: [0, 1] },
    { id: "l", kind: "leader", label: "leader", at: [1, 1] },
    { id: "C", kind: "server", label: "C", at: [2, 1] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 2] },
  ],
  steps: [
    { say: "One server is the leader, and `B` and `C` are two other servers. The leader finished Phase 1 with number 1 for every instance; the next page explains this.",
      do: [
        { op: "set", id: "a1", lines: ["promised 1"] },
        { op: "set", id: "a2", lines: ["promised 1"] },
        { op: "set", id: "a3", lines: ["promised 1"] },
        { op: "set", id: "l", lines: ["number 1"] },
        { op: "slots", id: "l", cells: [{ label: "1", state: "empty" }, { label: "2", state: "empty" }] },
        { op: "slots", id: "B", cells: [{ label: "1", state: "empty" }, { label: "2", state: "empty" }] },
        { op: "slots", id: "C", cells: [{ label: "1", state: "empty" }, { label: "2", state: "empty" }] },
      ] },
    { say: "Two clients send a command at the same time. They send it to the leader.",
      do: [
        { op: "msg", from: "c1", to: "l", label: "x" },
        { op: "msg", from: "c2", to: "l", label: "y" },
      ] },
    { say: "The leader decides the places. Command `x` gets instance 1, and command `y` gets instance 2.",
      do: [
        { op: "slots", id: "l", cells: [{ label: "1 x", state: "pending" }, { label: "2 y", state: "pending" }] },
      ] },
    { say: "The leader proposes `x` in instance 1 and `y` in instance 2.",
      do: [
        { op: "msg", from: "l", to: ["a1", "a2", "a3"], label: "accept 1, 1=x, 2=y" },
        { op: "set", id: "a1", lines: ["promised 1", "1=x (1)", "2=y (1)"] },
        { op: "set", id: "a2", lines: ["promised 1", "1=x (1)", "2=y (1)"] },
        { op: "set", id: "a3", lines: ["promised 1", "1=x (1)", "2=y (1)"] },
      ] },
    { say: "Acceptors `a1` and `a2` accepted in both instances. The leader counts a majority, so both commands are chosen.",
      do: [
        { op: "msg", from: "a1", to: "l", label: "accepted 1, inst 1, 2" },
        { op: "msg", from: "a2", to: "l", label: "accepted 1, inst 1, 2" },
        { op: "mark", id: "a1", state: "quorum" },
        { op: "mark", id: "a2", state: "quorum" },
        { op: "slots", id: "l", cells: [{ label: "1 x", state: "chosen" }, { label: "2 y", state: "chosen" }] },
      ] },
    { say: "The leader is also the distinguished learner. It tells the other servers what is chosen.",
      do: [
        { op: "msg", from: "l", to: ["B", "C"], label: "chosen 1=x, 2=y" },
        { op: "mark", id: "a1", state: "idle" },
        { op: "mark", id: "a2", state: "idle" },
        { op: "slots", id: "B", cells: [{ label: "1 x", state: "chosen" }, { label: "2 y", state: "chosen" }] },
        { op: "slots", id: "C", cells: [{ label: "1 x", state: "chosen" }, { label: "2 y", state: "chosen" }] },
      ] },
    { say: "Each server executes command 1, then command 2 (»).",
      do: [
        { op: "slots", id: "l", cells: [{ label: "1 x", state: "executed" }, { label: "2 y", state: "executed" }] },
        { op: "slots", id: "B", cells: [{ label: "1 x", state: "executed" }, { label: "2 y", state: "executed" }] },
        { op: "slots", id: "C", cells: [{ label: "1 x", state: "executed" }, { label: "2 y", state: "executed" }] },
      ] },
    { say: "Any server can give the output to a client. Here the leader answers both clients.",
      do: [
        { op: "msg", from: "l", to: "c1", label: "output of x" },
        { op: "msg", from: "l", to: "c2", label: "output of y" },
        { op: "set", id: "c1", lines: ["x is done"] },
        { op: "set", id: "c2", lines: ["y is done"] },
      ] },
  ],
};
export default scene;

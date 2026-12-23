// Paxos Made Simple, section 3, paragraphs 9 and 12: with a leader, a command
// needs only Phase 2.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The messages of one command",
  marks: { quorum: "majority" },
  grid: [3, 2],
  actors: [
    { id: "c", kind: "client", label: "client", at: [0, 0] },
    { id: "l", kind: "leader", label: "leader", at: [1, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
  ],
  steps: [
    { say: "The leader finished Phase 1 a long time ago, and command 1 is executed (»). The leader counts its messages with the acceptors, and the acceptors show only instance 2 and later.",
      do: [
        { op: "set", id: "a1", lines: ["promised 1"] },
        { op: "set", id: "a2", lines: ["promised 1"] },
        { op: "set", id: "a3", lines: ["promised 1"] },
        { op: "set", id: "l", lines: ["sent 0, got 0"] },
        { op: "slots", id: "l", cells: [{ label: "1 x", state: "executed" }, { label: "2", state: "empty" }, { label: "3", state: "empty" }] },
      ] },
    { say: "A client sends command `y` to the leader. The leader gives it instance 2.",
      do: [
        { op: "msg", from: "c", to: "l", label: "y" },
        { op: "slots", id: "l", cells: [{ label: "1 x", state: "executed" }, { label: "2 y", state: "pending" }, { label: "3", state: "empty" }] },
      ] },
    { say: "The leader sends one accept request to each acceptor. There is no Phase 1.",
      do: [
        { op: "msg", from: "l", to: ["a1", "a2", "a3"], label: "accept 1, 2=y" },
        { op: "set", id: "a1", lines: ["promised 1", "2=y (1)"] },
        { op: "set", id: "a2", lines: ["promised 1", "2=y (1)"] },
        { op: "set", id: "a3", lines: ["promised 1", "2=y (1)"] },
        { op: "set", id: "l", lines: ["sent 3, got 0"] },
      ] },
    { say: "Two acceptors answer. Two of three is a majority, so command 2 is chosen after one round trip.",
      do: [
        { op: "msg", from: "a1", to: "l", label: "accepted 1, inst 2" },
        { op: "msg", from: "a2", to: "l", label: "accepted 1, inst 2" },
        { op: "mark", id: "a1", state: "quorum" },
        { op: "mark", id: "a2", state: "quorum" },
        { op: "set", id: "l", lines: ["sent 3, got 2"] },
        { op: "slots", id: "l", cells: [{ label: "1 x", state: "executed" }, { label: "2 y", state: "chosen" }, { label: "3", state: "empty" }] },
      ] },
    { say: "The leader executes command 2 and gives the output to the client.",
      do: [
        { op: "msg", from: "l", to: "c", label: "output of y" },
        { op: "set", id: "c", lines: ["y is done"] },
        { op: "mark", id: "a1", state: "idle" },
        { op: "mark", id: "a2", state: "idle" },
        { op: "slots", id: "l", cells: [{ label: "1 x", state: "executed" }, { label: "2 y", state: "executed" }, { label: "3", state: "empty" }] },
      ] },
    { say: "The answer of acceptor `a3` comes later. The leader did not need it.",
      do: [
        { op: "msg", from: "a3", to: "l", label: "accepted 1, inst 2" },
        { op: "set", id: "l", lines: ["sent 3, got 3"] },
      ] },
    { say: "The client sends the next command, `z`. The leader gives it instance 3.",
      do: [
        { op: "msg", from: "c", to: "l", label: "z" },
        { op: "set", id: "c", lines: [] },
        { op: "slots", id: "l", cells: [{ label: "1 x", state: "executed" }, { label: "2 y", state: "executed" }, { label: "3 z", state: "pending" }] },
      ] },
    { say: "The cost is the same: one accept request for each acceptor.",
      do: [
        { op: "msg", from: "l", to: ["a1", "a2", "a3"], label: "accept 1, 3=z" },
        { op: "set", id: "a1", lines: ["promised 1", "2=y (1)", "3=z (1)"] },
        { op: "set", id: "a2", lines: ["promised 1", "2=y (1)", "3=z (1)"] },
        { op: "set", id: "a3", lines: ["promised 1", "2=y (1)", "3=z (1)"] },
        { op: "set", id: "l", lines: ["sent 6, got 3"] },
      ] },
    { say: "Another majority answers, and command 3 is chosen. Each command costs one round trip between the leader and a majority.",
      do: [
        { op: "msg", from: "a2", to: "l", label: "accepted 1, inst 3" },
        { op: "msg", from: "a3", to: "l", label: "accepted 1, inst 3" },
        { op: "mark", id: "a2", state: "quorum" },
        { op: "mark", id: "a3", state: "quorum" },
        { op: "set", id: "l", lines: ["sent 6, got 5"] },
        { op: "slots", id: "l", cells: [{ label: "1 x", state: "executed" }, { label: "2 y", state: "executed" }, { label: "3 z", state: "chosen" }] },
      ] },
  ],
};
export default scene;

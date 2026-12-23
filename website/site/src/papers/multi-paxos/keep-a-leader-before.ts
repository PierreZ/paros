// The scenario of section 3 of "Paxos Made Moderately Complex", with A and B for
// the two leaders. A `p2b` with another ballot and no slot is a refusal.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Before: two leaders that never wait",
  grid: [3, 2],
  actors: [
    { id: "A", kind: "leader", label: "A", at: [0, 0] },
    { id: "B", kind: "leader", label: "B", at: [2, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
  ],
  steps: [
    { say: "This is what PMMC wants to prevent: two leaders that never wait for each other. No process fails; leader A wants `x` in slot 1, and leader B wants `y`.",
      do: [
        { op: "set", id: "A", lines: ["wants x"] },
        { op: "set", id: "B", lines: ["wants y"] },
      ] },
    { say: "Acceptors 1 and 2 adopt ballot `(0,A)`.",
      do: [
        { op: "msg", from: "A", to: ["a1", "a2"], label: "p1a (0,A)" },
        { op: "set", id: "a1", lines: ["ballot (0,A)"] },
        { op: "set", id: "a2", lines: ["ballot (0,A)"] },
      ] },
    { say: "They accepted nothing, so leader A is free to propose `x`.",
      do: [
        { op: "msg", from: "a1", to: "A", label: "p1b (0,A): none" },
        { op: "msg", from: "a2", to: "A", label: "p1b (0,A): none" },
        { op: "set", id: "A", lines: ["wants x", "ballot (0,A)"] },
      ] },
    { say: "Acceptor 1 accepts `x`. The request to acceptor 2 is slow.",
      do: [
        { op: "msg", from: "A", to: "a1", label: "p2a (0,A), 1=x" },
        { op: "set", id: "a1", lines: ["ballot (0,A)", "1=x (0,A)"] },
        { op: "mark", id: "a1", state: "voted" },
      ] },
    { say: "Leader A gets one answer. At the same time acceptors 2 and 3 adopt ballot `(0,B)`, which is higher than `(0,A)`.",
      do: [
        { op: "msg", from: "a1", to: "A", label: "p2b (0,A), 1" },
        { op: "msg", from: "B", to: ["a2", "a3"], label: "p1a (0,B)" },
        { op: "set", id: "a2", lines: ["ballot (0,B)"] },
        { op: "set", id: "a3", lines: ["ballot (0,B)"] },
      ] },
    { say: "They accepted nothing, so leader B is free to propose `y`.",
      do: [
        { op: "msg", from: "a2", to: "B", label: "p1b (0,B): none" },
        { op: "msg", from: "a3", to: "B", label: "p1b (0,B): none" },
        { op: "set", id: "B", lines: ["wants y", "ballot (0,B)"] },
      ] },
    { say: "The slow request arrives at acceptor 2, which refuses it. Acceptor 3 accepts `y`; the request of leader B to acceptor 2 is slow.",
      do: [
        { op: "msg", from: "A", to: "a2", label: "p2a (0,A), 1=x" },
        { op: "msg", from: "B", to: "a3", label: "p2a (0,B), 1=y" },
        { op: "set", id: "a3", lines: ["ballot (0,B)", "1=y (0,B)"] },
        { op: "mark", id: "a3", state: "voted" },
      ] },
    { say: "Acceptor 2 answers with its higher ballot, so leader A knows that its ballot is stopped.",
      do: [
        { op: "msg", from: "a2", to: "A", label: "p2b (0,B)" },
        { op: "msg", from: "a3", to: "B", label: "p2b (0,B), 1" },
        { op: "set", id: "A", lines: ["stopped"] },
      ] },
    { say: "Leader A does not wait: it tries again with ballot `(1,A)`.",
      do: [
        { op: "msg", from: "A", to: ["a1", "a2"], label: "p1a (1,A)" },
        { op: "set", id: "a1", lines: ["ballot (1,A)", "1=x (0,A)"] },
        { op: "set", id: "a2", lines: ["ballot (1,A)"] },
        { op: "set", id: "A", lines: ["ballot (1,A)"] },
      ] },
    { say: "Acceptor 1 reports `x`, so leader A must propose `x`.",
      do: [
        { op: "msg", from: "a1", to: "A", label: "p1b: 1=x (0,A)" },
        { op: "msg", from: "a2", to: "A", label: "p1b: none" },
        { op: "set", id: "A", lines: ["must take x", "ballot (1,A)"] },
      ] },
    { say: "Now the request of leader B comes too late at acceptor 2. Acceptor 1 accepts `x` again; the new request to acceptor 2 is slow.",
      do: [
        { op: "msg", from: "B", to: "a2", label: "p2a (0,B), 1=y" },
        { op: "msg", from: "A", to: "a1", label: "p2a (1,A), 1=x" },
        { op: "set", id: "a1", lines: ["ballot (1,A)", "1=x (1,A)"] },
      ] },
    { say: "Leader B knows that its ballot is stopped.",
      do: [
        { op: "msg", from: "a2", to: "B", label: "p2b (1,A)" },
        { op: "msg", from: "a1", to: "A", label: "p2b (1,A), 1" },
        { op: "set", id: "B", lines: ["stopped"] },
      ] },
    { say: "Leader B does not wait: it tries again with ballot `(1,B)`.",
      do: [
        { op: "msg", from: "B", to: ["a2", "a3"], label: "p1a (1,B)" },
        { op: "set", id: "a2", lines: ["ballot (1,B)"] },
        { op: "set", id: "a3", lines: ["ballot (1,B)", "1=y (0,B)"] },
        { op: "set", id: "B", lines: ["ballot (1,B)"] },
      ] },
    { say: "Acceptor 3 reports `y`, so leader B must propose `y`. Each value has one acceptor of three, nothing is decided, and this can go on with no end.",
      do: [
        { op: "msg", from: "a2", to: "B", label: "p1b: none" },
        { op: "msg", from: "a3", to: "B", label: "p1b: 1=y (0,B)" },
        { op: "set", id: "B", lines: ["must take y", "ballot (1,B)"] },
      ] },
  ],
};
export default scene;

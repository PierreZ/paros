// Ours, from the text of section 3 of "Paxos Made Moderately Complex". It starts
// when ballot (1,A) stopped ballot (0,B) in the scene before.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "After: leader B watches and waits",
  grid: [3, 2],
  actors: [
    { id: "A", kind: "leader", label: "A", at: [0, 0] },
    { id: "B", kind: "leader", label: "B", at: [2, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
  ],
  steps: [
    { say: "Ballot `(1,A)` stopped ballot `(0,B)`, as before. But this time leader B does not start a higher ballot.",
      do: [
        { op: "set", id: "a1", lines: ["ballot (1,A)", "1=x (1,A)"] },
        { op: "set", id: "a2", lines: ["ballot (1,A)"] },
        { op: "set", id: "a3", lines: ["ballot (0,B)", "1=y (0,B)"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
        { op: "set", id: "A", lines: ["ballot (1,A)", "active"] },
        { op: "set", id: "B", lines: ["passive", "watches A"] },
      ] },
    { say: "Leader B sends a ping to leader A at regular times.",
      do: [
        { op: "msg", from: "B", to: "A", label: "ping" },
      ] },
    { say: "Leader A answers, so leader B waits.",
      do: [
        { op: "msg", from: "A", to: "B", label: "alive" },
      ] },
    { say: "Leader A has the time to finish Phase 2.",
      do: [
        { op: "msg", from: "A", to: ["a1", "a2", "a3"], label: "p2a (1,A), 1=x" },
        { op: "set", id: "a1", lines: ["ballot (1,A)", "1=x (1,A)"] },
        { op: "set", id: "a2", lines: ["ballot (1,A)", "1=x (1,A)"] },
        { op: "set", id: "a3", lines: ["ballot (1,A)", "1=x (1,A)"] },
        { op: "mark", id: "a2", state: "voted" },
      ] },
    { say: "Two of three is a majority, so slot 1 is decided.",
      do: [
        { op: "msg", from: "a1", to: "A", label: "p2b (1,A), 1" },
        { op: "msg", from: "a2", to: "A", label: "p2b (1,A), 1" },
        { op: "slots", id: "A", cells: [{ label: "1 x", state: "chosen" }, { label: "2", state: "empty" }] },
      ] },
    { say: "Leader B learns the decision.",
      do: [
        { op: "msg", from: "A", to: "B", label: "decision 1=x" },
        { op: "slots", id: "B", cells: [{ label: "1 x", state: "chosen" }, { label: "2", state: "empty" }] },
      ] },
    { say: "Later, leader A stops.",
      do: [
        { op: "mark", id: "A", state: "down" },
      ] },
    { say: "Leader B gets no answer to its ping. It waits until its timeout ends.",
      do: [
        { op: "msg", from: "B", to: "A", label: "ping", lost: true },
        { op: "set", id: "B", lines: ["passive", "timeout ends"] },
      ] },
    { say: "Only now does leader B start a higher ballot: `(2,B)`, for slot 2 and later.",
      do: [
        { op: "msg", from: "B", to: ["a1", "a2", "a3"], label: "p1a (2,B), slot 2+" },
        { op: "set", id: "a1", lines: ["ballot (2,B)", "1=x (1,A)"] },
        { op: "set", id: "a2", lines: ["ballot (2,B)", "1=x (1,A)"] },
        { op: "set", id: "a3", lines: ["ballot (2,B)", "1=x (1,A)"] },
        { op: "set", id: "B", lines: ["ballot (2,B)"] },
      ] },
    { say: "A majority adopted the ballot, and leader B is active. The cell has one leader again.",
      do: [
        { op: "msg", from: "a1", to: "B", label: "p1b (2,B): none" },
        { op: "msg", from: "a2", to: "B", label: "p1b (2,B): none" },
        { op: "msg", from: "a3", to: "B", label: "p1b (2,B): none" },
        { op: "set", id: "B", lines: ["ballot (2,B)", "active"] },
      ] },
  ],
};
export default scene;

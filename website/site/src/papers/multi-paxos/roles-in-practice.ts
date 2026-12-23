// The run is Figure 5 of "Paxos Made Moderately Complex", with one leader drawn
// (f = 1 needs two).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "One command through all the roles",
  grid: [3, 4],
  actors: [
    { id: "c", kind: "client", label: "client", at: [1, 0] },
    { id: "r1", kind: "replica", label: "r1", at: [0, 1] },
    { id: "r2", kind: "replica", label: "r2", at: [2, 1] },
    { id: "l", kind: "leader", label: "A", at: [1, 2] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 3] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 3] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 3] },
  ],
  groups: [
    { id: "rep", title: "replicas", members: ["r1", "r2"] },
    { id: "acc", title: "acceptors", members: ["a1", "a2", "a3"] },
  ],
  steps: [
    { say: "Leader A starts with ballot `(0,A)`: round 0 of leader A. It is passive until a majority of the acceptors adopts this ballot.",
      do: [
        { op: "set", id: "l", lines: ["ballot (0,A)", "passive"] },
      ] },
    { say: "Phase 1: leader A sends `p1a` to each acceptor. One ballot is for all the slots.",
      do: [
        { op: "msg", from: "l", to: ["a1", "a2", "a3"], label: "p1a (0,A)" },
        { op: "set", id: "a1", lines: ["ballot (0,A)"] },
        { op: "set", id: "a2", lines: ["ballot (0,A)"] },
        { op: "set", id: "a3", lines: ["ballot (0,A)"] },
      ] },
    { say: "Two acceptors answer with `p1b`: they adopted the ballot, and they accepted nothing. Two of three is a majority, so leader A becomes active.",
      do: [
        { op: "msg", from: "a1", to: "l", label: "p1b (0,A): none" },
        { op: "msg", from: "a2", to: "l", label: "p1b (0,A): none" },
        { op: "set", id: "l", lines: ["ballot (0,A)", "active"] },
      ] },
    { say: "A client sends command `x` to all the replicas.",
      do: [
        { op: "msg", from: "c", to: ["r1", "r2"], label: "request x" },
      ] },
    { say: "Each replica proposes `x` for its lowest slot that is not used. The leader needs only one of the two messages.",
      do: [
        { op: "msg", from: "r1", to: "l", label: "propose 1=x" },
        { op: "msg", from: "r2", to: "l", label: "propose 1=x" },
        { op: "slots", id: "l", cells: [{ label: "1 x", state: "pending" }] },
      ] },
    { say: "Phase 2: leader A sends `p2a` for slot 1, and each acceptor accepts.",
      do: [
        { op: "msg", from: "l", to: ["a1", "a2", "a3"], label: "p2a (0,A), 1=x" },
        { op: "set", id: "a1", lines: ["ballot (0,A)", "1=x (0,A)"] },
        { op: "set", id: "a2", lines: ["ballot (0,A)", "1=x (0,A)"] },
        { op: "set", id: "a3", lines: ["ballot (0,A)", "1=x (0,A)"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
      ] },
    { say: "Two acceptors answer with `p2b`. Two of three is a majority, so slot 1 is decided.",
      do: [
        { op: "msg", from: "a1", to: "l", label: "p2b (0,A), 1" },
        { op: "msg", from: "a2", to: "l", label: "p2b (0,A), 1" },
        { op: "slots", id: "l", cells: [{ label: "1 x", state: "chosen" }] },
      ] },
    { say: "Leader A sends the decision to the replicas. Slot 1 is the next slot of each replica, so each one executes `x`.",
      do: [
        { op: "msg", from: "l", to: ["r1", "r2"], label: "decision 1=x" },
        { op: "slots", id: "r1", cells: [{ label: "1 x", state: "executed" }] },
        { op: "slots", id: "r2", cells: [{ label: "1 x", state: "executed" }] },
      ] },
    { say: "Each replica answers the client. The client uses the first answer.",
      do: [
        { op: "msg", from: "r1", to: "c", label: "output of x" },
        { op: "msg", from: "r2", to: "c", label: "output of x" },
        { op: "set", id: "c", lines: ["has the output"] },
      ] },
  ],
};
export default scene;

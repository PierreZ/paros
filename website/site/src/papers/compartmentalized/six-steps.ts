// Section 3 and Table 1: MultiPaxos after each compartmentalization (f = 1).
// A step draws only the messages that its change touches.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The bottleneck moves six times",
  grid: [6, 5],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "c2", kind: "client", label: "c2", at: [2, 0] },
    { id: "c3", kind: "client", label: "c3", at: [4, 0] },
    { id: "b1", kind: "batcher", label: "b1", at: [0, 1], hidden: true },
    { id: "b2", kind: "batcher", label: "b2", at: [1, 1], hidden: true },
    { id: "u1", kind: "unbatcher", label: "u1", at: [3, 1], hidden: true },
    { id: "u2", kind: "unbatcher", label: "u2", at: [4, 1], hidden: true },
    { id: "p1", kind: "leader", label: "p1", at: [0, 2] },
    { id: "l1", kind: "proxy-leader", label: "l1", at: [1, 2], hidden: true },
    { id: "l2", kind: "proxy-leader", label: "l2", at: [2, 2], hidden: true },
    { id: "r1", kind: "replica", label: "r1", at: [3, 2] },
    { id: "r2", kind: "replica", label: "r2", at: [4, 2] },
    { id: "r3", kind: "replica", label: "r3", at: [5, 2], hidden: true },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 3] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 3] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 3] },
    { id: "a4", kind: "acceptor", label: "a4", at: [0, 4], hidden: true },
    { id: "a5", kind: "acceptor", label: "a5", at: [1, 4], hidden: true },
    { id: "a6", kind: "acceptor", label: "a6", at: [2, 4], hidden: true },
    { id: "c4", kind: "client", label: "c4", at: [5, 3], hidden: true },
  ],
  groups: [
    { id: "G", title: "acceptor grid", members: ["a1", "a2", "a3", "a4", "a5", "a6"], hidden: true },
  ],
  steps: [
    // v2: hot (p1)
    { say: "MultiPaxos. The leader sends each command to the acceptors and to the replicas, and it is the bottleneck.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "Phase2a" },
        { op: "msg", from: "p1", to: ["r1", "r2"], label: "chosen" },
      ] },
    { say: "First, the proxy leaders take the broadcast.",
      do: [
        { op: "show", id: ["l1", "l2"] },
        { op: "mark", id: "l1", state: "new" },
        { op: "mark", id: "l2", state: "new" },
      ] },
    // v2: hot (the acceptors)
    { say: "The leader sends one message to one proxy leader. Now the acceptors can be the bottleneck.",
      do: [
        { op: "msg", from: "p1", to: "l1", label: "Phase2a" },
        { op: "msg", from: "l1", to: ["a1", "a2"], label: "Phase2a" },
      ] },
    { say: "Second, the acceptors form a grid.",
      do: [
        { op: "show", id: ["G", "a4", "a5", "a6"] },
        { op: "mark", id: "l1", state: "idle" },
        { op: "mark", id: "l2", state: "idle" },
        { op: "mark", id: "G", state: "new" },
      ] },
    // v2: hot (the replicas)
    { say: "A command goes to one column, so each acceptor gets fewer commands. Now the replicas can be the bottleneck.",
      do: [{ op: "msg", from: "l2", to: ["a3", "a6"], label: "Phase2a" }] },
    { say: "Third, more replicas share the answers to the clients. The bottleneck is then the leader or the replicas.",
      do: [
        { op: "show", id: "r3" },
        { op: "mark", id: "G", state: "idle" },
        { op: "mark", id: "r3", state: "new" },
      ] },
    { do: [
        { op: "msg", from: "r1", to: "c1", label: "result" },
        { op: "msg", from: "r2", to: "c2", label: "result" },
        { op: "msg", from: "r3", to: "c3", label: "result" },
      ] },
    { say: "Fourth, reads take their own path: one row of acceptors, then one replica. They do not go through the leader.",
      do: [
        { op: "show", id: "c4" },
        { op: "mark", id: "r3", state: "idle" },
        { op: "mark", id: "c4", state: "new" },
        { op: "set", id: "c4", lines: ["reads"] },
      ] },
    { do: [
        { op: "msg", from: "c4", to: ["a1", "a2", "a3"], label: "read" },
        { op: "msg", from: "c4", to: "r3", label: "read" },
      ] },
    { say: "Fifth, for a system with batches: batchers make the batches in place of the leader.",
      do: [
        { op: "show", id: ["b1", "b2"] },
        { op: "mark", id: "c4", state: "idle" },
        { op: "mark", id: "b1", state: "new" },
        { op: "mark", id: "b2", state: "new" },
      ] },
    { say: "The leader gets one message for each batch, not one for each command.",
      do: [
        { op: "msg", from: "c1", to: "b1", label: "x" },
        { op: "msg", from: "c2", to: "b1", label: "y" },
        { op: "msg", from: "b1", to: "p1", label: "batch" },
      ] },
    { say: "Sixth, a replica gives the results of a batch to one unbatcher, and the unbatcher answers each client.",
      do: [
        { op: "show", id: ["u1", "u2"] },
        { op: "mark", id: "b1", state: "idle" },
        { op: "mark", id: "b2", state: "idle" },
        { op: "mark", id: "u1", state: "new" },
        { op: "mark", id: "u2", state: "new" },
      ] },
    { do: [
        { op: "msg", from: "r2", to: "u1", label: "results" },
        { op: "msg", from: "u1", to: "c1", label: "result" },
        { op: "msg", from: "u1", to: "c2", label: "result" },
      ] },
    { say: "Six times the same method: find the bottleneck, decouple, scale.",
      do: [
        { op: "mark", id: "u1", state: "idle" },
        { op: "mark", id: "u2", state: "idle" },
      ] },
  ],
};
export default scene;

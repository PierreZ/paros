// Section 9, "Scalog": the servers of Scalog beside the roles of Compartmentalized
// MultiPaxos. The aggregators of Scalog are not drawn. The paper does not
// say who sends the id to the ordering protocol: here s1 does. The values are examples.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "One bottleneck, or each one",
  grid: [4, 4],
  actors: [
    { id: "k1", kind: "client", label: "c1", at: [0, 0] },
    { id: "k2", kind: "client", label: "c2", at: [1, 0] },
    { id: "v1", kind: "log", label: "s1", at: [0, 1] },
    { id: "v2", kind: "log", label: "s2", at: [1, 1] },
    { id: "ord", kind: "log", label: "Paxos", at: [0, 2] },
    { id: "rep", kind: "replica", label: "r2", at: [0, 3], hidden: true },
    { id: "B", kind: "batcher", label: "b1", at: [2, 0], hidden: true },
    { id: "L", kind: "leader", label: "l1", at: [3, 0], hidden: true },
    { id: "P", kind: "proxy-leader", label: "p1", at: [3, 1], hidden: true },
    { id: "A", kind: "acceptor", label: "a1", at: [2, 1], hidden: true },
    { id: "R", kind: "replica", label: "r1", at: [3, 2], hidden: true },
    { id: "U", kind: "unbatcher", label: "u1", at: [2, 2], hidden: true },
  ],
  groups: [
    { id: "SH", title: "Shard", members: ["v1", "v2"] },
    { id: "CM", title: "Compartmentalized", members: ["B", "L", "P", "A", "R", "U"], hidden: true },
  ],
  marks: { hot: "bottleneck" },
  steps: [
    { say: "In Scalog, clients send values to many servers, not to one leader.",
      do: [
        { op: "msg", from: "k1", to: "v1", label: "a, b" },
        { op: "msg", from: "k2", to: "v2", label: "c, d" },
        { op: "set", id: "v1", lines: ["a, b"] },
        { op: "set", id: "v2", lines: ["c, d"] },
      ] },
    { say: "The servers `s1` and `s2` of one shard copy their batches to each other. Scalog replicates the values before it orders them.",
      do: [
        { op: "msg", from: "v1", to: "v2", label: "a, b" },
        { op: "msg", from: "v2", to: "v1", label: "c, d" },
        { op: "set", id: "v1", lines: ["a, b", "c, d"] },
        { op: "set", id: "v2", lines: ["a, b", "c, d"] },
      ] },
    { say: "From time to time, the batches of the servers are sealed and get an id. Scalog also has aggregators, which this drawing leaves out.",
      do: [
        { op: "set", id: "v1", lines: ["a, b", "c, d", "sealed: 1"] },
        { op: "set", id: "v2", lines: ["a, b", "c, d", "sealed: 1"] },
      ] },
    { say: "Only the id goes to a protocol such as MultiPaxos, which gives it a place in the log. Here `s1` sends it: the paper names no sender.",
      do: [
        { op: "msg", from: "v1", to: "ord", label: "id 1" },
        { op: "set", id: "ord", lines: ["0: id 1"] },
      ] },
    { say: "Scalog stops here: it is a log, and it has no replicas. For a state machine, you must add them.",
      do: [
        { op: "show", id: ["rep"] },
        { op: "mark", id: "rep", state: "new" },
        { op: "set", id: "rep", lines: ["you add", "it"] },
      ] },
    { say: "If you do not split these replicas, they become the bottleneck.",
      do: [
        { op: "mark", id: "rep", state: "hot" },
        { op: "set", id: "rep", lines: ["limit"] },
      ] },
    { say: "Compartmentalized MultiPaxos has batchers. They solve the same problem as the servers of Scalog.",
      do: [
        { op: "show", id: ["CM", "B"] },
        { op: "mark", id: "B", state: "new" },
        { op: "set", id: "B", lines: ["batches"] },
      ] },
    { say: "But it also has a step for each of the other bottlenecks. Proxy leaders take work from the leader.",
      do: [
        { op: "show", id: ["L", "P"] },
        { op: "mark", id: "B", state: "idle" },
        { op: "mark", id: "P", state: "new" },
        { op: "set", id: "L", lines: ["orders"] },
        { op: "set", id: "P", lines: ["sends", "counts"] },
      ] },
    { say: "Flexible quorums let you add acceptors, and reads and writes take separate paths.",
      do: [
        { op: "show", id: ["A"] },
        { op: "mark", id: "P", state: "idle" },
        { op: "mark", id: "A", state: "new" },
        { op: "set", id: "A", lines: ["grid"] },
      ] },
    { say: "You add replicas for the reads, and unbatchers send the results to the clients.",
      do: [
        { op: "show", id: ["R", "U"] },
        { op: "mark", id: "A", state: "idle" },
        { op: "mark", id: "R", state: "new" },
        { op: "mark", id: "U", state: "new" },
        { op: "set", id: "R", lines: ["executes"] },
        { op: "set", id: "U", lines: ["answers"] },
      ] },
    { say: "The two also fail in different ways. A failed batcher loses only its own commands that it has not sent.",
      do: [
        { op: "mark", id: "R", state: "idle" },
        { op: "mark", id: "U", state: "idle" },
        { op: "mark", id: "B", state: "down" },
        { op: "set", id: "B", lines: ["its own", "are lost"] },
      ] },
    { say: "In Scalog, the servers `s1` and `s2` get the new values `e` and `f`. They are not yet replicated.",
      do: [
        { op: "msg", from: "k1", to: "v1", label: "e" },
        { op: "msg", from: "k2", to: "v2", label: "f" },
        { op: "set", id: "v1", lines: ["e"] },
        { op: "set", id: "v2", lines: ["f"] },
      ] },
    { say: "Now `s1` fails. The values that are not yet replicated are lost on all the servers of its shard, so `f` is lost too.",
      do: [
        { op: "mark", id: "v1", state: "down" },
        { op: "set", id: "v1", lines: ["e: lost"] },
        { op: "set", id: "v2", lines: ["f: lost"] },
      ] },
  ],
};
export default scene;

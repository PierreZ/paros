// Section 9, "Scalog", with the shard, the local cuts and the aggregator of
// section 8.7. The paper does not say who sends the id to the ordering protocol,
// or how the local cuts give the id: here s1 sends it. The values are examples.
// r1 is the replica that you add to Scalog; the roles on the right are those of
// Compartmentalized MultiPaxos.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The path of a value in Scalog",
  grid: [4, 4],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "c2", kind: "client", label: "c2", at: [1, 0] },
    { id: "s1", kind: "log", label: "s1", at: [0, 1] },
    { id: "s2", kind: "log", label: "s2", at: [1, 1] },
    { id: "ord", kind: "log", label: "Paxos", at: [0, 2] },
    { id: "agg", kind: "log", label: "aggr.", at: [1, 2] },
    { id: "r1", kind: "replica", label: "r1", at: [0, 3], hidden: true },
    { id: "b1", kind: "batcher", label: "b1", at: [2, 0], hidden: true },
    { id: "p1", kind: "leader", label: "p1", at: [3, 0], hidden: true },
    { id: "a1", kind: "acceptor", label: "a1", at: [2, 1], hidden: true },
    { id: "l1", kind: "proxy-leader", label: "l1", at: [3, 1], hidden: true },
    { id: "d1", kind: "unbatcher", label: "d1", at: [2, 2], hidden: true },
    { id: "r2", kind: "replica", label: "r2", at: [3, 2], hidden: true },
  ],
  groups: [
    { id: "SH", title: "shard", members: ["s1", "s2"] },
    { id: "CM", title: "Compartmentalized", members: ["b1", "p1", "l1", "a1", "r2", "d1"], hidden: true },
  ],
  marks: { hot: "bottleneck" },
  steps: [
    { say: "Clients send values to many servers, not to one leader. The servers `s1` and `s2` are one group, a shard.",
      do: [
        { op: "msg", from: "c1", to: "s1", label: "a, b" },
        { op: "msg", from: "c2", to: "s2", label: "c, d" },
        { op: "set", id: "s1", lines: ["a, b"] },
        { op: "set", id: "s2", lines: ["c, d"] },
      ] },
    { say: "The servers of a shard copy their batches to each other. Scalog replicates the values before it orders them.",
      do: [
        { op: "msg", from: "s1", to: "s2", label: "a, b" },
        { op: "msg", from: "s2", to: "s1", label: "c, d" },
        { op: "set", id: "s1", lines: ["a, b", "c, d"] },
        { op: "set", id: "s2", lines: ["a, b", "c, d"] },
      ] },
    { say: "Each server tells the aggregator (`aggr.`) what it has: its local cut. In the test of the paper, it does so after every 100 commands (section 8.7).",
      do: [
        { op: "msg", from: "s1", to: "agg", label: "local cut" },
        { op: "msg", from: "s2", to: "agg", label: "local cut" },
      ] },
    { say: "From time to time, the batches of the servers are sealed and get an id.",
      do: [
        { op: "set", id: "s1", lines: ["a, b", "c, d", "sealed: 1"] },
        { op: "set", id: "s2", lines: ["a, b", "c, d", "sealed: 1"] },
      ] },
    { say: "Only the id goes to a protocol such as MultiPaxos, which gives it a place in the log. Here `s1` sends it: the paper names no sender.",
      do: [
        { op: "msg", from: "s1", to: "ord", label: "id 1" },
        { op: "set", id: "ord", lines: ["0: id 1"] },
      ] },
    { say: "Scalog stops here: it is a log, and it has no replicas. For a state machine, you must add them.",
      do: [
        { op: "show", id: "r1" },
        { op: "mark", id: "r1", state: "new" },
        { op: "set", id: "r1", lines: ["you add", "it"] },
      ] },
    { say: "If you do not split these replicas, they become the bottleneck.",
      do: [
        { op: "mark", id: "r1", state: "hot" },
        { op: "set", id: "r1", lines: ["limit"] },
      ] },
    { say: "Now a failure. The servers `s1` and `s2` get the new values `e` and `f`, which are not yet replicated.",
      do: [
        { op: "msg", from: "c1", to: "s1", label: "e" },
        { op: "msg", from: "c2", to: "s2", label: "f" },
        { op: "mark", id: "r1", state: "idle" },
        { op: "set", id: "r1", lines: [] },
        { op: "set", id: "s1", lines: ["e"] },
        { op: "set", id: "s2", lines: ["f"] },
      ] },
    { say: "Server `s1` fails.",
      do: [{ op: "mark", id: "s1", state: "down" }] },
    { say: "The values that are not yet replicated are lost on all the servers of the shard. So `f` is lost too.",
      do: [
        { op: "set", id: "s1", lines: ["e: lost"] },
        { op: "set", id: "s2", lines: ["f: lost"] },
      ] },
    { say: "In Compartmentalized MultiPaxos, the batchers solve the same problem as the servers of Scalog.",
      do: [
        { op: "show", id: ["CM", "b1"] },
        { op: "mark", id: "b1", state: "new" },
        { op: "set", id: "b1", lines: ["batches"] },
      ] },
    { say: "Proxy leaders, flexible quorums, unbatchers and separate paths for reads and writes remove the other bottlenecks. Scalog does not do this.",
      do: [
        { op: "show", id: ["p1", "l1", "a1", "r2", "d1"] },
        { op: "mark", id: "b1", state: "idle" },
        { op: "set", id: "p1", lines: ["orders"] },
        { op: "set", id: "l1", lines: ["sends", "counts"] },
        { op: "set", id: "a1", lines: ["grid"] },
        { op: "set", id: "r2", lines: ["executes"] },
        { op: "set", id: "d1", lines: ["answers"] },
      ] },
  ],
};
export default scene;

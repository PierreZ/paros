// Section 10, with the order of the bottlenecks of section 8.4 (without batches) and
// the gains of section 10. One box is one role, and its lines give the copies. The
// path goes around the grid, from the client back to the client.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Find, decouple, scale, and again",
  grid: [3, 3],
  actors: [
    { id: "c", kind: "client", label: "clients", at: [0, 0] },
    { id: "B", kind: "batcher", label: "batchers", at: [1, 0], hidden: true },
    { id: "L", kind: "leader", label: "leader", at: [2, 0] },
    { id: "A", kind: "acceptor", label: "acceptors", at: [1, 1] },
    { id: "P", kind: "proxy-leader", label: "proxies", at: [2, 1], hidden: true },
    { id: "U", kind: "unbatcher", label: "unbatchers", at: [1, 2], hidden: true },
    { id: "R", kind: "replica", label: "replicas", at: [2, 2] },
  ],
  steps: [
    { say: "Find the bottleneck. In MultiPaxos it is the leader: it orders each command, sends it to the acceptors, counts the votes and tells the replicas.",
      do: [
        { op: "set", id: "L", lines: ["orders", "sends", "counts"] },
        // v2: hot on L
      ] },
    { say: "The slowest role sets the throughput of all.",
      do: [
        { op: "msg", from: "c", to: "L", label: "commands" },
        { op: "set", id: "L", lines: ["orders", "sends", "counts", "bottleneck"] },
        // v2: meter on each role, in each step
      ] },
    { say: "Decouple: a new role, the proxy leader, takes the work of sending and counting.",
      do: [
        { op: "show", id: ["P"] },
        { op: "mark", id: "P", state: "new" },
        { op: "set", id: "L", lines: ["orders"] },
        { op: "set", id: "P", lines: ["sends", "counts"] },
      ] },
    { say: "Now another role is the slowest: the proxy leaders.",
      do: [
        { op: "mark", id: "P", state: "idle" },
        { op: "msg", from: "L", to: "P", label: "commands" },
        { op: "set", id: "P", lines: ["2 copies", "bottleneck"] },
        // v2: hot on P
      ] },
    { say: "Scale: add copies of the slow role. In its test with writes only, the paper goes from 2 proxy leaders to 7 (section 8.4).",
      do: [
        { op: "set", id: "P", lines: ["7 copies"] },
      ] },
    { say: "The bottleneck moves again, to the replicas. Do the same again, and again.",
      do: [
        { op: "msg", from: "P", to: "R", label: "commands" },
        { op: "set", id: "R", lines: ["bottleneck"] },
        // v2: hot on R
      ] },
    { say: "Each role gets its step: the acceptors, the replicas, and the batchers and unbatchers for batches.",
      do: [
        { op: "show", id: ["B", "U"] },
        { op: "set", id: "R", lines: ["more copies"] },
        { op: "set", id: "A", lines: ["a grid"] },
        { op: "set", id: "P", lines: ["more copies"] },
        { op: "set", id: "B", lines: ["copies"] },
        { op: "set", id: "U", lines: ["copies"] },
      ] },
    { say: "Writes only: the paper measures 6 times the throughput of MultiPaxos.",
      do: [
        { op: "set", id: "c", lines: ["writes: 6×"] },
        // v2: chart
      ] },
    { say: "With 90% reads, the paper measures 16 times the throughput.",
      do: [
        { op: "set", id: "c", lines: ["writes: 6×", "90% reads: 16×"] },
        // v2: chart
      ] },
    { say: "Two limits stay. One leader orders all the writes, and each replica executes each write.",
      do: [
        { op: "set", id: "L", lines: ["orders", "limit"] },
        { op: "set", id: "R", lines: ["more copies", "limit"] },
        // v2: hot on L and R
      ] },
  ],
};
export default scene;

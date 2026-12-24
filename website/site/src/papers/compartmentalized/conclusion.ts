// Section 10, told with the ablation of section 8.4 (Figure 31a, writes only, no
// batches): each number of copies and each throughput is the paper's. One box is one
// role. The load bar of the clients is the throughput, and it is full at 150,000.
// The path goes around the grid, from the client back to the client.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Find, decouple, scale, and again",
  grid: [3, 3],
  actors: [
    { id: "c", kind: "client", label: "clients", at: [0, 0] },
    { id: "B", kind: "batcher", label: "batchers", at: [1, 0], hidden: true },
    { id: "L", kind: "leader", label: "leader", at: [2, 0] },
    { id: "A", kind: "acceptor", label: "acceptors", at: [1, 1] },
    { id: "P", kind: "proxy-leader", label: "proxy leaders", at: [2, 1], hidden: true },
    { id: "U", kind: "unbatcher", label: "unbatchers", at: [1, 2], hidden: true },
    { id: "R", kind: "replica", label: "replicas", at: [2, 2] },
  ],
  marks: { hot: "bottleneck" },
  steps: [
    { say: "Find the bottleneck. In MultiPaxos it is the leader, and the paper measures about 25,000 writes per second (section 8.4).",
      do: [
        { op: "msg", from: "c", to: "L", label: "writes" },
        { op: "mark", id: "L", state: "hot" },
        { op: "set", id: "L", lines: ["orders", "sends", "counts"] },
        { op: "meter", id: "c", value: 25 / 150, label: "25,000/s" },
      ] },
    { say: "Decouple: a new role, the proxy leader, sends the messages and counts the votes. The leader only orders.",
      do: [
        { op: "show", id: "P" },
        { op: "mark", id: "P", state: "new" },
        { op: "mark", id: "L", state: "idle" },
        { op: "set", id: "L", lines: ["orders"] },
        { op: "set", id: "P", lines: ["2 copies"] },
        { op: "set", id: "R", lines: ["2 copies"] },
      ] },
    { say: "The leader hands each write to one proxy leader. The paper now measures about 70,000 writes per second.",
      do: [
        { op: "msg", from: "L", to: "P", label: "writes" },
        { op: "mark", id: "P", state: "idle" },
        { op: "meter", id: "c", value: 70 / 150, label: "70,000/s" },
      ] },
    { say: "Look for the next bottleneck: it is now the two proxy leaders.",
      do: [{ op: "mark", id: "P", state: "hot" }] },
    { say: "Scale: add copies of the slow role. With 7 proxy leaders, the paper measures about 135,000 writes per second.",
      do: [
        { op: "mark", id: "P", state: "idle" },
        { op: "set", id: "P", lines: ["7 copies"] },
        { op: "meter", id: "c", value: 135 / 150, label: "135,000/s" },
      ] },
    { say: "The bottleneck moves again, to the replicas.",
      do: [
        { op: "msg", from: "P", to: "R", label: "writes" },
        { op: "mark", id: "R", state: "hot" },
      ] },
    { say: "With a third replica and 10 proxy leaders, the paper measures about 150,000 writes per second. Now the leader is the bottleneck.",
      do: [
        { op: "set", id: "R", lines: ["3 copies"] },
        { op: "set", id: "P", lines: ["10 copies"] },
        { op: "mark", id: "R", state: "idle" },
        { op: "mark", id: "L", state: "hot" },
        { op: "meter", id: "c", value: 1, label: "150,000/s" },
      ] },
    { say: "Other loads have other steps: a grid of acceptors, and batchers and unbatchers for batches.",
      do: [
        { op: "show", id: ["B", "U"] },
        { op: "mark", id: "L", state: "idle" },
        { op: "set", id: "A", lines: ["a grid"] },
      ] },
    { say: "Reads skip the leader. The client asks one row of the grid, then one replica executes the read (not drawn), so more replicas give more reads.",
      do: [{ op: "msg", from: "c", to: "A", label: "PreRead⟨⟩" }] },
    { say: "Two limits stay for the writes. One leader orders all of them, and each replica executes all of them.",
      do: [
        { op: "mark", id: "L", state: "hot" },
        { op: "mark", id: "R", state: "hot" },
      ] },
  ],
};
export default scene;

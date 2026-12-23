// Section 8.1: why more machines help only after the split. The load bars are
// a drawing, not a measurement.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Machines that wait, machines that work",
  grid: [4, 3],
  actors: [
    { id: "m1", kind: "leader", label: "m1", at: [0, 0] },
    { id: "m2", kind: "log", label: "m2", at: [1, 0] },
    { id: "m3", kind: "log", label: "m3", at: [2, 0] },
    { id: "m4", kind: "log", label: "m4", at: [3, 0], hidden: true },
    { id: "P", kind: "proposer", label: "proposer", at: [0, 1], hidden: true },
    { id: "L", kind: "proxy-leader", label: "proxy", at: [1, 1], hidden: true },
    { id: "A", kind: "acceptor", label: "acceptor", at: [2, 1], hidden: true },
    { id: "R", kind: "replica", label: "replica", at: [3, 1], hidden: true },
    { id: "x1", kind: "leader", label: "x1", at: [0, 2], hidden: true },
    { id: "x2", kind: "log", label: "x2", at: [1, 2], hidden: true },
    { id: "x3", kind: "log", label: "x3", at: [2, 2], hidden: true },
    { id: "xp", kind: "proxy-leader", label: "p1, p2", at: [3, 2], hidden: true },
  ],
  groups: [
    { id: "MP", title: "MultiPaxos", members: ["m1", "m2", "m3", "m4"] },
    { id: "CM", title: "Compartmentalized MultiPaxos", members: ["P", "L", "A", "R"], hidden: true },
    { id: "XM", title: "Between the two", members: ["x1", "x2", "x3", "xp"], hidden: true },
  ],
  marks: { hot: "bottleneck" },
  steps: [
    { say: "MultiPaxos runs on three machines in the paper. The leader is the bottleneck (section 8.1); the load bars are our drawing, not a measurement.",
      do: [
        { op: "mark", id: "m1", state: "hot" },
        { op: "meter", id: "m1", value: 1, label: "full" },
      ] },
    { say: "The other machines wait for the leader, so they are not fully used.",
      do: [
        { op: "meter", id: "m2", value: 0.25, label: "waits" },
        { op: "meter", id: "m3", value: 0.25, label: "waits" },
      ] },
    { say: "Add a machine. The leader is still full, so MultiPaxos does not get faster: it cannot use the machine.",
      do: [
        { op: "show", id: "m4" },
        { op: "mark", id: "m4", state: "new" },
        { op: "meter", id: "m4", value: 0.25, label: "waits" },
      ] },
    { say: "Now split the roles. The paper deploys 2 proposers, 10 proxy leaders, 4 acceptors and 4 replicas: 6.66 times the machines (section 8.1).",
      do: [
        { op: "hide", id: "m4" },
        { op: "show", id: ["CM", "P", "L", "A", "R"] },
        { op: "set", id: "P", lines: ["2"] },
        { op: "set", id: "L", lines: ["10"] },
        { op: "set", id: "A", lines: ["2 × 2"] },
        { op: "set", id: "R", lines: ["4"] },
      ] },
    { say: "The leader is still the bottleneck, but it has much less work for each command. So the machines that waited can work.",
      do: [
        { op: "mark", id: "P", state: "hot" },
        { op: "meter", id: "P", value: 1, label: "full" },
        { op: "meter", id: "L", value: 0.9, label: "works" },
        { op: "meter", id: "A", value: 0.6, label: "works" },
        { op: "meter", id: "R", value: 0.9, label: "works" },
      ] },
    { say: "You can also stop between the two, and split only some bottlenecks. Our example: MultiPaxos with two proxy leaders and nothing else.",
      do: [
        { op: "show", id: ["XM", "x1", "x2", "x3", "xp"] },
        { op: "mark", id: "xp", state: "new" },
      ] },
    { say: "Few machines, or high throughput: the two protocols are the two ends of one trade-off.",
      do: [
        { op: "mark", id: "xp", state: "idle" },
        { op: "title", id: "MP", title: "MultiPaxos: few machines" },
        { op: "title", id: "CM", title: "Compartmentalized: high throughput" },
      ] },
  ],
};
export default scene;

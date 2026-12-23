// Section 9, "SEDA Architecture" and "Multithreaded Replication": the same cut inside
// one machine, then between machines. The counts of threads are examples.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The same cut, inside a machine and between machines",
  grid: [3, 5],
  actors: [
    { id: "srv", kind: "leader", label: "l1", at: [1, 0] },
    { id: "recv", kind: "leader", label: "receive", at: [0, 1], hidden: true },
    { id: "seq", kind: "leader", label: "order", at: [1, 1], hidden: true },
    { id: "send", kind: "leader", label: "send", at: [2, 1], hidden: true },
    { id: "t1", kind: "leader", label: "t1", at: [0, 2], hidden: true },
    { id: "t2", kind: "leader", label: "t2", at: [1, 2], hidden: true },
    { id: "t3", kind: "leader", label: "t3", at: [2, 2], hidden: true },
    { id: "L", kind: "leader", label: "l2", at: [1, 3], hidden: true },
    { id: "P1", kind: "proxy-leader", label: "p1", at: [0, 4], hidden: true },
    { id: "P2", kind: "proxy-leader", label: "p2", at: [1, 4], hidden: true },
    { id: "P3", kind: "proxy-leader", label: "p3", at: [2, 4], hidden: true },
  ],
  groups: [
    { id: "M1", title: "modules", members: ["recv", "seq", "send"], hidden: true },
    { id: "M2", title: "threads", members: ["t1", "t2", "t3"], hidden: true },
  ],
  steps: [
    { say: "A leader on one machine receives, orders and sends. Here, one thread does it all.",
      do: [
        { op: "set", id: "srv", lines: ["1 thread"] },
        // v2: hot on srv
      ] },
    { say: "SEDA cuts a server into modules. For this leader, one module receives, one orders and one sends.",
      do: [
        { op: "show", id: ["recv", "seq", "send", "M1"] },
        { op: "set", id: "recv", lines: ["1 thread"] },
        { op: "set", id: "seq", lines: ["1 thread"] },
        { op: "set", id: "send", lines: ["1 thread"] },
      ] },
    { say: "A queue joins each module to the next one.",
      do: [
        { op: "msg", from: "recv", to: "seq", label: "queue" },
        { op: "msg", from: "seq", to: "send", label: "queue" },
      ] },
    { say: "Each module has its own threads. Give more threads to the slow one, so that it is not the bottleneck.",
      do: [
        { op: "set", id: "send", lines: ["3 threads"] },
      ] },
    { say: "Another way: each thread receives, orders and sends, but only for its own log entries. The threads take the entries in turn, as in Mencius.",
      do: [
        { op: "show", id: ["t1", "t2", "t3", "M2"] },
        { op: "set", id: "t1", lines: ["0, 3, 6"] },
        { op: "set", id: "t2", lines: ["1, 4, 7"] },
        { op: "set", id: "t3", lines: ["2, 5, 8"] },
      ] },
    { say: "Both ways stay inside a single machine. So they can only use what this machine has.",
      do: [
        { op: "title", id: "M1", title: "modules: one machine" },
        { op: "title", id: "M2", title: "threads: one machine" },
      ] },
    { say: "Compartmentalization makes the cut between machines. The leader `l2` only orders, and proxy leaders send.",
      do: [
        { op: "show", id: ["L", "P1", "P2", "P3"] },
        { op: "set", id: "L", lines: ["orders"] },
        { op: "set", id: "P1", lines: ["sends"] },
        { op: "set", id: "P2", lines: ["sends"] },
        { op: "set", id: "P3", lines: ["sends"] },
      ] },
    { say: "The leader sends the `Phase2a⟨i, x⟩` of each log entry to one proxy leader. Three machines share the work of sending.",
      do: [
        { op: "msg", from: "L", to: "P1", label: "i = 0" },
        { op: "msg", from: "L", to: "P2", label: "i = 1" },
        { op: "msg", from: "L", to: "P3", label: "i = 2" },
        { op: "set", id: "P1", lines: ["sends 0"] },
        { op: "set", id: "P2", lines: ["sends 1"] },
        { op: "set", id: "P3", lines: ["sends 2"] },
      ] },
    { say: "The two fit together: each machine can also use threads.",
      do: [
        { op: "set", id: "P1", lines: ["sends 0", "3 threads"] },
        { op: "set", id: "P2", lines: ["sends 1", "3 threads"] },
        { op: "set", id: "P3", lines: ["sends 2", "3 threads"] },
      ] },
  ],
};
export default scene;

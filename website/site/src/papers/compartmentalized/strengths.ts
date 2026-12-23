// Section 1, the strengths. The title of the outer frame has the machines and
// the throughput as multiples of MultiPaxos, the only form that the paper's
// introduction gives. The number of boxes is not the number of machines.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Small changes to your protocol",
  grid: [4, 4],
  actors: [
    { id: "p1", kind: "leader", label: "p1", at: [0, 0] },
    { id: "r1", kind: "replica", label: "r1", at: [1, 0] },
    { id: "r2", kind: "replica", label: "r2", at: [2, 0] },
    { id: "r3", kind: "replica", label: "r3", at: [3, 0], hidden: true },
    { id: "l1", kind: "proxy-leader", label: "l1", at: [0, 1], hidden: true },
    { id: "l2", kind: "proxy-leader", label: "l2", at: [1, 1], hidden: true },
    { id: "l3", kind: "proxy-leader", label: "l3", at: [2, 1], hidden: true },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 2] },
    { id: "a4", kind: "acceptor", label: "a4", at: [0, 3], hidden: true },
    { id: "a5", kind: "acceptor", label: "a5", at: [1, 3], hidden: true },
    { id: "a6", kind: "acceptor", label: "a6", at: [2, 3], hidden: true },
  ],
  groups: [
    { id: "all", title: "machines 1×, throughput 1×", members: ["p1", "r3", "a4"] },
    { id: "L", title: "proxy leaders", members: ["l1", "l2", "l3"], hidden: true },
    { id: "A", title: "acceptors", members: ["a1", "a2", "a3"] },
    { id: "G", title: "acceptor grid", members: ["a1", "a2", "a3", "a4", "a5", "a6"], hidden: true },
  ],
  steps: [
    // v2: meter (the machines and the throughput, as two bars)
    { say: "MultiPaxos is the base: count its machines as 1 and its throughput as 1." },
    { say: "You start from the protocol that you run. You do not replace it.",
      do: [{ op: "title", id: "all", title: "your protocol" }] },
    { say: "First change: the proxy leaders. The other parts stay the same.",
      do: [
        { op: "show", id: ["L", "l1", "l2", "l3"] },
        { op: "mark", id: "L", state: "new" },
        { op: "title", id: "all", title: "your protocol, one change" },
      ] },
    { say: "Next change: a grid of acceptors.",
      do: [
        { op: "hide", id: "A" },
        { op: "show", id: ["G", "a4", "a5", "a6"] },
        { op: "mark", id: "L", state: "idle" },
        { op: "mark", id: "G", state: "new" },
        { op: "title", id: "all", title: "your protocol, two changes" },
      ] },
    { say: "Then more replicas. After each change you have a protocol that works.",
      do: [
        { op: "show", id: "r3" },
        { op: "mark", id: "G", state: "idle" },
        { op: "mark", id: "r3", state: "new" },
        { op: "title", id: "all", title: "your protocol, three changes" },
      ] },
    { say: "With writes only, 6.66 times the machines give 6 times the throughput. The drawing does not show every machine.",
      do: [
        { op: "mark", id: "r3", state: "idle" },
        { op: "title", id: "all", title: "machines 6.66×, throughput 6×" },
      ] },
    { say: "With a mix of reads and writes, 4.33 times the machines give 16 times the throughput.",
      do: [{ op: "title", id: "all", title: "machines 4.33×, throughput 16×" }] },
    { say: "These results need no perfect failure detector, no special hardware, no uniform access, no synchronized clocks and no partition by key." },
  ],
};
export default scene;

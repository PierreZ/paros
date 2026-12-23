// Section 9, "Read Leases": a lease of the leader, then Paxos Quorum Leases. Five
// nodes, three holders and the slow clock are an example of this drawing: the paper
// says only that a lease needs clocks. The leaderless read is in read-without-clock.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Reads with a lease",
  grid: [3, 3],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "c2", kind: "client", label: "c2", at: [1, 0] },
    { id: "c3", kind: "client", label: "c3", at: [2, 0] },
    { id: "n1", kind: "log", label: "n1", at: [0, 1] },
    { id: "n2", kind: "log", label: "n2", at: [1, 1] },
    { id: "n3", kind: "log", label: "n3", at: [2, 1] },
    { id: "n4", kind: "log", label: "n4", at: [0, 2] },
    { id: "n5", kind: "log", label: "n5", at: [1, 2] },
  ],
  marks: { hot: "bottleneck" },
  steps: [
    { say: "The leader `n1` takes a lease. Until the lease ends, no other node can become leader.",
      do: [
        { op: "set", id: "n1", lines: ["leader", "lease", "k = 1"] },
      ] },
    { say: "A client asks the leader for `k`.",
      do: [
        { op: "msg", from: "c1", to: "n1", label: "read k" },
      ] },
    { say: "The leader answers alone, with no message to the other nodes.",
      do: [
        { op: "msg", from: "n1", to: "c1", label: "k = 1" },
        { op: "set", id: "c1", lines: ["k = 1"] },
      ] },
    { say: "But all the reads go to one node. The leader is the bottleneck for reads.",
      do: [
        { op: "msg", from: "c1", to: "n1", label: "read k" },
        { op: "msg", from: "c2", to: "n1", label: "read k" },
        { op: "msg", from: "c3", to: "n1", label: "read k" },
        { op: "mark", id: "n1", state: "hot" },
        { op: "set", id: "c1", lines: [] },
      ] },
    { say: "Paxos Quorum Leases: any set of nodes can hold the lease, not only the leader.",
      do: [
        { op: "mark", id: "n1", state: "idle" },
        { op: "set", id: "n2", lines: ["lease", "k = 1"] },
        { op: "set", id: "n3", lines: ["lease", "k = 1"] },
      ] },
    { say: "Now each client can ask a different holder of the lease.",
      do: [
        { op: "msg", from: "c1", to: "n1", label: "read k" },
        { op: "msg", from: "c2", to: "n2", label: "read k" },
        { op: "msg", from: "c3", to: "n3", label: "read k" },
      ] },
    { say: "Each holder answers alone.",
      do: [
        { op: "msg", from: "n1", to: "c1", label: "k = 1" },
        { op: "msg", from: "n2", to: "c2", label: "k = 1" },
        { op: "msg", from: "n3", to: "c3", label: "k = 1" },
        { op: "set", id: "c1", lines: ["k = 1"] },
        { op: "set", id: "c2", lines: ["k = 1"] },
        { op: "set", id: "c3", lines: ["k = 1"] },
      ] },
    { say: "A write must then reach a majority that includes all the nodes with a lease.",
      do: [
        { op: "lit", set: "W", ids: ["n1", "n2", "n3"], title: "write quorum" },
        { op: "set", id: "c1", lines: [] },
        { op: "set", id: "c2", lines: [] },
        { op: "set", id: "c3", lines: [] },
      ] },
    { say: "So the write `k = 2` (its client and its votes are not drawn) goes to all the nodes with a lease. No holder keeps the old value.",
      do: [
        { op: "msg", from: "n1", to: ["n2", "n3"], label: "k = 2" },
        { op: "set", id: "n1", lines: ["leader", "lease", "k = 2"] },
        { op: "set", id: "n2", lines: ["lease", "k = 2"] },
        { op: "set", id: "n3", lines: ["lease", "k = 2"] },
      ] },
    { say: "Now an example of a bad clock. The lease of `n3` ends, but its clock is slow, so `n3` thinks that the lease is still good.",
      do: [
        { op: "lit", set: "W", ids: null },
        { op: "set", id: "n3", lines: ["slow clock", "k = 2"] },
      ] },
    { say: "The next write does not need `n3`. It reaches the majority `n1`, `n2` and `n4`.",
      do: [
        { op: "msg", from: "n1", to: ["n2", "n4"], label: "k = 3" },
        { op: "lit", set: "W", ids: ["n1", "n2", "n4"], title: "write quorum" },
        { op: "set", id: "n1", lines: ["leader", "lease", "k = 3"] },
        { op: "set", id: "n2", lines: ["lease", "k = 3"] },
        { op: "set", id: "n4", lines: ["k = 3"] },
      ] },
    { say: "Then a client asks `n3`.",
      do: [
        { op: "msg", from: "c3", to: "n3", label: "read k" },
        { op: "lit", set: "W", ids: null },
      ] },
    { say: "The node `n3` answers alone, with old data. This is why a lease needs clocks that agree.",
      do: [
        { op: "msg", from: "n3", to: "c3", label: "k = 2" },
        { op: "set", id: "c3", lines: ["old: k = 2"] },
      ] },
  ],
};
export default scene;

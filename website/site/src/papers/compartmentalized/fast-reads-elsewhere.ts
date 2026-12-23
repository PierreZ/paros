// Section 9, "Read Leases": a lease of the leader, Paxos Quorum Leases, then the
// leaderless read of section 3.4. Five nodes, three holders and the slow clock are
// an example of this drawing: the paper says only that a lease needs clocks.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Reads with a lease, and with no clock",
  grid: [3, 5],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "c2", kind: "client", label: "c2", at: [1, 0] },
    { id: "c3", kind: "client", label: "c3", at: [2, 0] },
    { id: "n1", kind: "leader", label: "n1", at: [0, 1] },
    { id: "n2", kind: "replica", label: "n2", at: [1, 1] },
    { id: "n3", kind: "replica", label: "n3", at: [2, 1] },
    { id: "n4", kind: "replica", label: "n4", at: [0, 2] },
    { id: "n5", kind: "replica", label: "n5", at: [1, 2] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 4], hidden: true },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 4], hidden: true },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 4], hidden: true },
    { id: "c4", kind: "client", label: "c4", at: [0, 3], hidden: true },
    { id: "r1", kind: "replica", label: "r1", at: [2, 3], hidden: true },
  ],
  groups: [
    { id: "W", title: "write quorum", members: ["n1", "n2", "n3"], hidden: true },
    { id: "RQ", title: "read quorum", members: ["a1", "a2"], hidden: true },
  ],
  steps: [
    { say: "The leader `n1` takes a lease. Until the lease ends, no other node can become leader.",
      do: [
        { op: "set", id: "n1", lines: ["k = 1", "lease"] },
      ] },
    { say: "So the leader answers a read alone, with no message to the other nodes.",
      do: [
        { op: "msg", from: "c1", to: "n1", label: "read k" },
        { op: "set", id: "c1", lines: ["k = 1"] },
      ] },
    { say: "But all the reads go to one node. The leader is the bottleneck for reads.",
      do: [
        { op: "msg", from: "c1", to: "n1", label: "read" },
        { op: "msg", from: "c2", to: "n1", label: "read" },
        { op: "msg", from: "c3", to: "n1", label: "read" },
        { op: "set", id: "n1", lines: ["k = 1", "lease", "bottleneck"] },
        // v2: hot on n1
      ] },
    { say: "Paxos Quorum Leases: a set of nodes holds the lease.",
      do: [
        { op: "set", id: "c1", lines: [] },
        { op: "set", id: "n1", lines: ["k = 1", "lease"] },
        { op: "set", id: "n2", lines: ["k = 1", "lease"] },
        { op: "set", id: "n3", lines: ["k = 1", "lease"] },
      ] },
    { say: "Each of these nodes answers reads alone.",
      do: [
        { op: "msg", from: "c1", to: "n1", label: "read k" },
        { op: "msg", from: "c2", to: "n2", label: "read k" },
        { op: "msg", from: "c3", to: "n3", label: "read k" },
        { op: "set", id: "c1", lines: ["k = 1"] },
        { op: "set", id: "c2", lines: ["k = 1"] },
        { op: "set", id: "c3", lines: ["k = 1"] },
      ] },
    { say: "A write must then reach a majority that includes all the nodes with a lease.",
      do: [
        { op: "show", id: ["W"] },
        { op: "mark", id: "W", state: "quorum" },
        { op: "set", id: "c1", lines: [] },
        { op: "set", id: "c2", lines: [] },
        { op: "set", id: "c3", lines: [] },
      ] },
    { say: "So the write `k = 2` goes to all the nodes with a lease, and no holder keeps the old value.",
      do: [
        { op: "msg", from: "n1", to: ["n2", "n3"], label: "k = 2" },
        { op: "set", id: "n1", lines: ["k = 2", "lease"] },
        { op: "set", id: "n2", lines: ["k = 2", "lease"] },
        { op: "set", id: "n3", lines: ["k = 2", "lease"] },
      ] },
    { say: "Now an example of a bad clock. The lease of `n3` ends, but its clock is slow, so `n3` thinks that the lease is still good.",
      do: [
        { op: "hide", id: ["W"] },
        { op: "set", id: "n3", lines: ["k = 2", "slow clock"] },
      ] },
    { say: "The next write does not need `n3`. It reaches the majority `n1`, `n2` and `n4`.",
      do: [
        { op: "msg", from: "n1", to: ["n2", "n4"], label: "k = 3" },
        { op: "set", id: "n1", lines: ["k = 3", "lease"] },
        { op: "set", id: "n2", lines: ["k = 3", "lease"] },
        { op: "set", id: "n4", lines: ["k = 3"] },
      ] },
    { say: "Then `n3` answers a read alone, with old data. This is why a lease needs clocks that agree.",
      do: [
        { op: "msg", from: "n3", to: "c3", label: "k = 2" },
        { op: "set", id: "c3", lines: ["old: k = 2"] },
      ] },
    { say: "The leaderless read uses no clock. The client asks a read quorum of acceptors first, then one replica.",
      do: [
        { op: "show", id: ["a1", "a2", "a3", "c4", "r1"] },
        { op: "set", id: "r1", lines: ["k = 3"] },
      ] },
    { say: "It sends `PreRead⟨⟩` to each acceptor of the read quorum.",
      do: [
        { op: "msg", from: "c4", to: ["a1", "a2"], label: "PreRead⟨⟩" },
        { op: "show", id: ["RQ"] },
        { op: "mark", id: "RQ", state: "quorum" },
      ] },
    { say: "Each acceptor of the read quorum answers with its vote watermark `w`. The client takes the highest one, `i`.",
      do: [
        { op: "msg", from: "a1", to: "c4", label: "PreReadAck⟨w⟩" },
        { op: "msg", from: "a2", to: "c4", label: "PreReadAck⟨w⟩" },
        { op: "set", id: "c4", lines: ["highest: i"] },
      ] },
    { say: "Then the client asks any one replica, which answers when it has executed the log entry `i`. No leader and no clock takes part.",
      do: [
        { op: "msg", from: "c4", to: "r1", label: "Read⟨k, i⟩" },
        { op: "msg", from: "r1", to: "c4", label: "k = 3" },
        { op: "set", id: "c4", lines: ["k = 3"] },
      ] },
  ],
};
export default scene;

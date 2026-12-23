// Section 8.6: writes and reads in a CRAQ chain. The paper deploys six nodes;
// four are enough for the idea. The key and its values are examples.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A read during a write",
  grid: [3, 3],
  actors: [
    { id: "w", kind: "client", label: "writer", at: [0, 0] },
    { id: "q1", kind: "client", label: "c1", at: [1, 0] },
    { id: "n1", kind: "log", label: "head", at: [0, 1] },
    { id: "n2", kind: "log", label: "n2", at: [1, 1] },
    { id: "n3", kind: "log", label: "n3", at: [2, 1] },
    { id: "n4", kind: "log", label: "tail", at: [2, 2] },
    { id: "q2", kind: "client", label: "c2", at: [1, 2] },
  ],
  marks: { hot: "bottleneck" },
  steps: [
    { say: "A CRAQ chain goes from the head to the tail. The paper deploys six nodes (section 8.6); four nodes and the key `k` are our example.",
      do: ["n1", "n2", "n3", "n4"].map((id) => ({ op: "set" as const, id, lines: ["k = 1"] })) },
    { say: "A read goes to any node, here `n2`.",
      do: [{ op: "msg", from: "q1", to: "n2", label: "read k" }] },
    { say: "`n2` has no unacknowledged write of `k`. So it answers immediately and alone.",
      do: [{ op: "msg", from: "n2", to: "q1", label: "k = 1" }] },
    { say: "A write goes to the head.",
      do: [{ op: "msg", from: "w", to: "n1", label: "write k = 2" }, { op: "set", id: "n1", lines: ["k = 2", "no ack yet"] }] },
    { say: "It goes down the chain, from node to node.",
      do: [{ op: "msg", from: "n1", to: "n2", label: "k = 2" }, { op: "set", id: "n2", lines: ["k = 2", "no ack yet"] }] },
    { do: [{ op: "msg", from: "n2", to: "n3", label: "k = 2" }, { op: "set", id: "n3", lines: ["k = 2", "no ack yet"] }] },
    { say: "The write arrives at the tail. At the same time, another client reads `k` at `n2`.",
      do: [
        { op: "msg", from: "n3", to: "n4", label: "k = 2" },
        { op: "msg", from: "q2", to: "n2", label: "read k" },
        { op: "set", id: "n4", lines: ["k = 2"] },
      ] },
    { say: "`n2` has a write of `k` with no acknowledgement. So it does not answer: it sends the read to the tail.",
      do: [{ op: "msg", from: "n2", to: "n4", label: "read k" }] },
    { say: "The tail executes the read immediately and answers the client.",
      do: [{ op: "msg", from: "n4", to: "q2", label: "k = 2" }] },
    { say: "The acknowledgement of the write goes back up the chain, from node to node.",
      do: [{ op: "msg", from: "n4", to: "n3", label: "ack" }, { op: "set", id: "n3", lines: ["k = 2"] }] },
    { do: [{ op: "msg", from: "n3", to: "n2", label: "ack" }, { op: "set", id: "n2", lines: ["k = 2"] }] },
    { say: "The acknowledgement arrives at the head. Now each node can answer a read of `k` alone again.",
      do: [{ op: "msg", from: "n2", to: "n1", label: "ack" }, { op: "set", id: "n1", lines: ["k = 2"] }] },
    { say: "Now all the clients use `k`, and the nodes have a new write of `k` in progress. In the extreme, all the reads go to the tail, and one node limits the throughput (section 8.6).",
      do: [
        { op: "set", id: "n1", lines: ["k = 3", "no ack yet"] },
        { op: "set", id: "n2", lines: ["k = 3", "no ack yet"] },
        { op: "set", id: "n3", lines: ["k = 3", "no ack yet"] },
        { op: "mark", id: "n4", state: "hot" },
        { op: "set", id: "n4", lines: ["all reads"] },
      ] },
  ],
};
export default scene;

// Section 3.4, the leaderless read, beside the leases of section 9. Three acceptors
// with a majority as the read quorum, and the log entries 3 and 4, are examples.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A read with no lease and no clock",
  grid: [3, 2],
  actors: [
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 0] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 0] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 0] },
    { id: "c", kind: "client", label: "c1", at: [1, 1] },
    { id: "r1", kind: "replica", label: "r1", at: [2, 1] },
  ],
  steps: [
    { say: "The leaderless read of the paper uses no clock. The client asks a read quorum of acceptors, here `a1` and `a3`, then one replica.",
      do: [
        { op: "lit", set: "R", ids: ["a1", "a3"], title: "read quorum" },
        { op: "set", id: "a1", lines: ["voted: 3"] },
        { op: "set", id: "a2", lines: ["voted: 4"] },
        { op: "set", id: "a3", lines: ["voted: 4"] },
        { op: "set", id: "r1", lines: ["did 0 to 3"] },
      ] },
    { say: "It sends `PreRead⟨⟩` to each acceptor of the read quorum.",
      do: [
        { op: "msg", from: "c", to: ["a1", "a3"], label: "PreRead⟨⟩" },
      ] },
    { say: "Each one answers with its vote watermark: the largest log entry in which it voted.",
      do: [
        { op: "msg", from: "a1", to: "c", label: "PreReadAck⟨3⟩" },
        { op: "msg", from: "a3", to: "c", label: "PreReadAck⟨4⟩" },
        { op: "set", id: "c", lines: ["highest: 4"] },
      ] },
    { say: "The client sends its read `x` to any one replica, with the highest watermark.",
      do: [
        { op: "msg", from: "c", to: "r1", label: "Read⟨x, 4⟩" },
        { op: "set", id: "r1", lines: ["did 0 to 3", "x waits: 4"] },
      ] },
    { say: "The replica waits until it executed log entry 4.",
      do: [
        { op: "set", id: "r1", lines: ["did 0 to 4"] },
      ] },
    { say: "Then it executes the read and answers. No leader, no lease and no clock takes part.",
      do: [
        { op: "msg", from: "r1", to: "c", label: "result" },
        { op: "set", id: "c", lines: ["result"] },
      ] },
  ],
};
export default scene;

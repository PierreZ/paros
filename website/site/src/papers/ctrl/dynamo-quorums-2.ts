// Section 6, "Dynamo-Style Quorums": the same query for an update that is not committed.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The same query for an update that is not committed",
  grid: [3, 3],
  marks: { chosen: "has the update" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [1, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [1, 2] },
    { id: "s4", kind: "server", label: "S4", at: [2, 1] },
  ],
  steps: [
    { say: "Our example again, with N = 3 and W = 2. The update has the timestamp 9, and it reaches only `S3`.",
      do: [
        { op: "msg", from: "s1", to: "s3", label: "K = w, time 9" },
        { op: "msg", from: "s1", to: ["s2", "s4"], label: "K = w, time 9", lost: true },
        { op: "set", id: "s1", lines: ["coordinator"] },
        { op: "set", id: "s2", lines: ["time 7"] },
        { op: "set", id: "s4", lines: ["time 7"] },
        { op: "set", id: "s3", lines: ["time 9"] },
        { op: "slots", id: "s3", cells: [{ label: "K = w" }] },
        { op: "mark", id: "s3", state: "chosen" },
      ] },
    { say: "The coordinator fails before W nodes have the update, so the client gets no acknowledgement. The next node in the ring is the coordinator for the next request.",
      do: [{ op: "mark", id: "s1", state: "down" }] },
    { say: "The value at `S3` becomes corrupted.",
      do: [
        { op: "slots", id: "s3", cells: [{ label: "K = ?", state: "faulty" }] },
        { op: "mark", id: "s3", state: "idle" },
      ] },
    { say: "`S3` queries the two other nodes that are responsible for `K`.",
      do: [{ op: "msg", from: "s3", to: ["s2", "s4"], label: "⟨K, 9⟩?" }] },
    { say: "Both do not have the update. With N − W + 1 = 2 such answers, at most one node had it, and W is 2.",
      do: [
        { op: "msg", from: "s2", to: "s3", label: "do not have it" },
        { op: "msg", from: "s4", to: "s3", label: "do not have it" },
      ] },
    { say: "So the update was not committed. `S3` knows this without a leader.",
      do: [
        { op: "set", id: "s3", lines: ["time 9 is", "not committed"] },
      ] },
  ],
};
export default scene;

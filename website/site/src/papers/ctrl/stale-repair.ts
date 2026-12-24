// Section 1, the example of a quorum system with one corrupted copy. The nodes,
// the values and the versions are ours: the paper tells the example in words.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A node repairs its copy from a stale node",
  grid: [4, 2],
  marks: { wrong: "a read misses the new value" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [1, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [1, 1] },
    { id: "s4", kind: "server", label: "S4", at: [2, 1] },
    { id: "s5", kind: "server", label: "S5", at: [3, 1] },
  ],
  steps: [
    { say: "Our example of section 1: a write or a read needs three of five nodes. The new value `v2` is on `S1`, `S2` and `S3`.",
      do: [
        { op: "slots", id: "s1", cells: [{ label: "v2", state: "chosen" }] },
        { op: "slots", id: "s2", cells: [{ label: "v2", state: "chosen" }] },
        { op: "slots", id: "s3", cells: [{ label: "v2", state: "chosen" }] },
        { op: "slots", id: "s4", cells: [{ label: "v1" }] },
        { op: "slots", id: "s5", cells: [{ label: "v1" }] },
        { op: "set", id: "s4", lines: ["stale"] },
        { op: "set", id: "s5", lines: ["stale"] },
      ] },
    { say: "`S4` and `S5` recovered a moment ago, so they still hold the old value `v1`. Now the copy of `S1` becomes corrupted.",
      do: [{ op: "slots", id: "s1", cells: [{ label: "v2", state: "faulty" }] }] },
    { say: "At the same time, `S2` and `S3` fail.",
      do: [{ op: "mark", id: "s2", state: "down" }, { op: "mark", id: "s3", state: "down" }] },
    { say: "`S1` knows that its copy is bad. It asks one other node that it can reach.",
      do: [{ op: "msg", from: "s1", to: "s4", label: "your copy?" }] },
    { say: "`S4` answers with its stale value, and `S1` \"fixes\" its copy with it.",
      do: [
        { op: "msg", from: "s4", to: "s1", label: "v1" },
        { op: "slots", id: "s1", cells: [{ label: "v1" }] },
      ] },
    { say: "Before the repair, each read quorum had a node that stored `v2`. Now `S1`, `S4` and `S5` are a read quorum that knows only `v1`.",
      do: [
        { op: "lit", set: "R", ids: ["s1", "s4", "s5"], title: "a read quorum" },
        { op: "mark", id: "s1", state: "wrong" },
      ] },
  ],
};
export default scene;

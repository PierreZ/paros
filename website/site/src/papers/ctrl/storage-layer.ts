// Sections 3.3 and 3.3.1: the three requirements of CLSTORE, on the three structures.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Three requirements, three structures",
  grid: [3, 3],
  actors: [
    { id: "d", kind: "log", label: "distributed recovery", at: [1, 0] },
    { id: "c", kind: "log", label: "CLSTORE", at: [1, 1] },
    { id: "l", kind: "log", label: "log", at: [0, 2] },
    { id: "s", kind: "log", label: "snapshot", at: [1, 2] },
    { id: "m", kind: "log", label: "metainfo", at: [2, 2] },
  ],
  steps: [
    { say: "Our drawing of sections 3.3 and 3.3.1: CLSTORE is the storage layer of a node. It keeps the three structures of the node on its disk.",
      do: [
        { op: "slots", id: "l", cells: [{ label: "e1" }, { label: "e2" }, { label: "e3" }] },
        { op: "slots", id: "s", cells: [{ label: "c1" }, { label: "c2" }, { label: "c3" }] },
        { op: "slots", id: "m", cells: [{ label: "all" }] },
      ] },
    { say: "The unit of the log is one entry, and the unit of a snapshot is one chunk. The metainfo is one unit.",
      do: [
        { op: "set", id: "l", lines: ["unit: entry"] },
        { op: "set", id: "s", lines: ["unit: chunk"] },
        { op: "set", id: "m", lines: ["unit: file"] },
      ] },
    { say: "First requirement, detect: CLSTORE finds that an entry is faulty.",
      do: [
        { op: "msg", from: "l", to: "c", label: "e2 is faulty" },
        { op: "slots", id: "l", cells: [{ label: "e1" }, { label: "e2", state: "faulty" }, { label: "e3" }] },
        { op: "set", id: "c", lines: ["1. detect"] },
      ] },
    { say: "Second requirement, distinguish: did a crash cut the write, or did the disk corrupt the entry later? An error here can violate safety.",
      do: [{ op: "set", id: "c", lines: ["1. detect", "2. crash or", "corruption?"] }] },
    { say: "Third requirement, identify: the faulty entry is the one of epoch 1 and index 2. CLSTORE gives this name to the distributed recovery.",
      do: [{ op: "set", id: "c", lines: ["1. detect", "2. corruption", "3. identify"] }, { op: "msg", from: "c", to: "d", label: "⟨1, 2⟩ is faulty" }] },
    { say: "The distributed recovery gets only this entry from another node (not drawn). The rest of the log stays as it is.",
      do: [
        { op: "msg", from: "d", to: "c", label: "correct e2" },
        { op: "slots", id: "l", cells: [{ label: "e1" }, { label: "e2", state: "chosen" }, { label: "e3" }] },
        { op: "set", id: "l", lines: ["e2 repaired"] },
        { op: "set", id: "c", lines: [] },
      ] },
  ],
};
export default scene;

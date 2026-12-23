// Section 2.1: what a file system does with a block error and with a corrupted
// block. One column for each case.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The path of a fault to the storage system",
  grid: [3, 3],
  marks: { wrong: "bad data with no error" },
  actors: [
    { id: "a1", kind: "server", label: "S1", at: [0, 0] },
    { id: "a2", kind: "server", label: "S2", at: [1, 0] },
    { id: "a3", kind: "server", label: "S3", at: [2, 0] },
    { id: "f1", kind: "log", label: "many FS", at: [0, 1] },
    { id: "f2", kind: "log", label: "ext4", at: [1, 1] },
    { id: "f3", kind: "log", label: "btrfs", at: [2, 1] },
    { id: "d1", kind: "log", label: "disk 1", at: [0, 2] },
    { id: "d2", kind: "log", label: "disk 2", at: [1, 2] },
    { id: "d3", kind: "log", label: "disk 3", at: [2, 2] },
  ],
  steps: [
    { say: "The cases of section 2.1, one in each column. Disk 1 has a block error, and disks 2 and 3 have a corrupted block.",
      do: [
        { op: "set", id: "d1", lines: ["block error"] },
        { op: "set", id: "d2", lines: ["corrupted"] },
        { op: "set", id: "d3", lines: ["corrupted"] },
        { op: "slots", id: "d1", cells: [{ label: "A", state: "faulty" }] },
        { op: "slots", id: "d2", cells: [{ label: "A", state: "faulty" }] },
        { op: "slots", id: "d3", cells: [{ label: "A", state: "faulty" }] },
      ] },
    { say: "Each node reads block `A` through its file system: \"many FS\" does what many file systems do.",
      do: [
        { op: "msg", from: "a1", to: "f1", label: "read A" },
        { op: "msg", from: "a2", to: "f2", label: "read A" },
        { op: "msg", from: "a3", to: "f3", label: "read A" },
      ] },
    { do: [
      { op: "msg", from: "f1", to: "d1", label: "read A" },
      { op: "msg", from: "f2", to: "d2", label: "read A" },
      { op: "msg", from: "f3", to: "d3", label: "read A" },
    ] },
    { say: "Disk 1 finds the problem itself and returns an error. Disks 2 and 3 did not detect the corruption, so they return bad bytes as if they were good.",
      do: [
        { op: "msg", from: "d1", to: "f1", label: "error" },
        { op: "msg", from: "d2", to: "f2", label: "bad bytes" },
        { op: "msg", from: "d3", to: "f3", label: "bad bytes" },
      ] },
    { say: "Many file systems only pass the fault on. `S1` gets the error, and `S2` gets bad bytes with no error.",
      do: [
        { op: "msg", from: "f1", to: "a1", label: "error" },
        { op: "msg", from: "f2", to: "a2", label: "bad bytes" },
        { op: "set", id: "a1", lines: ["error"] },
        { op: "set", id: "a2", lines: ["bad bytes"] },
        { op: "mark", id: "a2", state: "wrong" },
      ] },
    { say: "A few file systems change the fault into another one: btrfs sees the corruption and returns an error.",
      do: [
        { op: "msg", from: "f3", to: "a3", label: "error" },
        { op: "set", id: "a3", lines: ["error"] },
      ] },
  ],
};
export default scene;

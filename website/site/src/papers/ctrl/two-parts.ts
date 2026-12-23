// Section 1: the two components of CTRL and the three techniques that the
// introduction names. The entries and the order of the steps are our example.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const full = [ok("1"), ok("2"), ok("3")];

const scene: Scene = {
  title: "The storage layer detects, the protocol repairs",
  grid: [3, 2],
  actors: [
    { id: "p2", kind: "server", label: "S2", at: [0, 0] },
    { id: "p1", kind: "server", label: "S1", at: [1, 0] },
    { id: "p3", kind: "server", label: "S3", at: [2, 0] },
    { id: "d2", kind: "log", label: "disk S2", at: [0, 1] },
    { id: "d1", kind: "log", label: "disk S1", at: [1, 1] },
    { id: "d3", kind: "log", label: "disk S3", at: [2, 1] },
  ],
  groups: [
    { id: "P", title: "distributed recovery protocol", members: ["p1", "p2", "p3"] },
    { id: "D", title: "local storage layer", members: ["d1", "d2", "d3"] },
  ],
  steps: [
    { say: "Our example of section 1: three nodes, and `S1` is the leader. Each node has the two components of CTRL.",
      do: [
        { op: "set", id: "p1", lines: ["leader"] },
        { op: "slots", id: "d1", cells: full },
        { op: "slots", id: "d2", cells: full },
        { op: "slots", id: "d3", cells: full },
      ] },
    { say: "Entry 2 becomes corrupted on the disk of `S1`.",
      do: [{ op: "slots", id: "d1", cells: [ok("1"), { label: "2", state: "faulty" }, ok("3")] }] },
    { say: "The storage layer detects it, and tells it apart from a write that a crash cut (technique 1).",
      do: [{ op: "set", id: "d1", lines: ["2: corruption"] }] },
    { say: "The storage layer does not repair and does not delete. It says which entry is faulty.",
      do: [
        { op: "msg", from: "d1", to: "p1", label: "2 is faulty" },
        { op: "set", id: "p1", lines: ["leader", "needs 2"] },
      ] },
    { say: "The recovery protocol asks the other nodes. It must find out if entry 2 is committed (technique 2).",
      do: [{ op: "msg", from: "p1", to: ["p2", "p3"], label: "entry 2?" }] },
    { do: [{ op: "msg", from: "p2", to: "p1", label: "have" }, { op: "msg", from: "p3", to: "p1", label: "have" }] },
    { say: "The redundant copies repair the faulty one.",
      do: [
        { op: "msg", from: "p1", to: "d1", label: "write 2" },
        { op: "slots", id: "d1", cells: full },
        { op: "set", id: "d1", lines: [] },
        { op: "set", id: "p1", lines: ["leader"] },
      ] },
    { say: "For snapshots, the leader starts the snapshot on all nodes (technique 3).",
      do: [{ op: "msg", from: "p1", to: ["p2", "p3"], label: "snapshot now" }] },
    { say: "So the snapshots are identical, and one node can repair the snapshot of another.",
      do: [
        { op: "set", id: "d1", lines: ["snapshot X"] },
        { op: "set", id: "d2", lines: ["snapshot X"] },
        { op: "set", id: "d3", lines: ["snapshot X"] },
      ] },
  ],
};
export default scene;

// Section 7, "Generic Approaches": a fault of a node against a fault of a data item.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const bad = (l: string) => ({ label: l, state: "faulty" as const });
const all = [ok("1"), ok("2"), ok("3")];

const scene: Scene = {
  title: "What is faulty: a node, or a data item?",
  grid: [1, 3],
  marks: { chosen: "committed", retired: "counted as a faulty node" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [0, 2] },
  ],
  steps: [
    { say: "Our example for section 7: three nodes with the same committed entries.",
      do: [
        { op: "slots", id: "s1", cells: all },
        { op: "slots", id: "s2", cells: all },
        { op: "slots", id: "s3", cells: all },
      ] },
    { say: "Each node has one corrupted entry, and each time it is another entry.",
      do: [
        { op: "slots", id: "s1", cells: [bad("1"), ok("2"), ok("3")] },
        { op: "slots", id: "s2", cells: [ok("1"), bad("2"), ok("3")] },
        { op: "slots", id: "s3", cells: [ok("1"), ok("2"), bad("3")] },
      ] },
    { say: "A generic approach considers a node as faulty if any of its data is corrupted. So all three nodes are faulty.",
      do: ["s1", "s2", "s3"].map((id) => ({ op: "mark" as const, id, state: "retired" as const })) },
    { say: "XFT, for example, tolerates ⌊(N − 1) / 2⌋ faults in total. That is one of three nodes, so this state is outside its limit." },
    { say: "CTRL considers each data item apart. All nodes are up, and each entry has two correct copies.",
      do: ["s1", "s2", "s3"].map((id) => ({ op: "mark" as const, id, state: "idle" as const })) },
    { say: "So CTRL repairs each entry from another node, although data on all nodes was corrupted.",
      do: [
        { op: "slots", id: "s1", cells: all },
        { op: "slots", id: "s2", cells: all },
        { op: "slots", id: "s3", cells: all },
      ] },
  ],
};
export default scene;

// Section 5.1.1, "Targeted Corruptions": four of the 4,096 combinations. The paper
// gives the counts; the four cases of the drawing are our examples.
import type { Scene } from "../../papers";

/** The four entries of a node; `bad` names the corrupted ones. */
const log = (bad = "") => ["1", "2", "3", "4"].map((l) => (bad.includes(l)
  ? { label: l, state: "faulty" as const } : { label: l, state: "chosen" as const }));

const scene: Scene = {
  title: "Four entries on three nodes",
  grid: [1, 3],
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [0, 2] },
  ],
  steps: [
    { say: "The test of section 5.1.1: four log entries, and each one is on all three nodes. We draw four of the 4,096 combinations.",
      do: ["s1", "s2", "s3"].map((id) => ({ op: "slots" as const, id, cells: log() })) },
    { say: "Our example 1: only one node has corrupted entries. This is one of the 46 cases from which the original systems recover.",
      do: [{ op: "slots", id: "s1", cells: log("23") }] },
    { say: "Our example 2: two nodes have corrupted entries, and `S3` is intact. A recovery is possible, but the original systems are unsafe or unavailable.",
      do: [{ op: "slots", id: "s2", cells: log("3") }] },
    { say: "Our example 3: each node has a corrupted entry. A recovery is still possible, because at least one intact copy of each entry exists.",
      do: [
        { op: "slots", id: "s1", cells: log("1") },
        { op: "slots", id: "s2", cells: log("2") },
        { op: "slots", id: "s3", cells: log("34") },
      ] },
    { say: "CTRL recovers here: each faulty entry comes from a node with an intact copy.",
      do: ["s1", "s2", "s3"].map((id) => ({ op: "slots" as const, id, cells: log() })) },
    { say: "Our example 4: entry 2 is corrupted on all three nodes. No recovery is possible, and CTRL stays unavailable.",
      do: ["s1", "s2", "s3"].map((id) => ({ op: "slots" as const, id, cells: log("2") })) },
  ],
};
export default scene;

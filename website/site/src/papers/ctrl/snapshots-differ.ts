// Section 3.5.1, the first two paragraphs: each node takes its own snapshot at its own index.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const none = { label: "", state: "empty" as const };
const log = [ok("1"), ok("2"), ok("3"), ok("4")];

const scene: Scene = {
  title: "Three nodes, three different snapshots",
  grid: [2, 3],
  marks: { chosen: "committed", retired: "it does not fit" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [0, 2] },
    { id: "d1", kind: "log", label: "snapshot 1", at: [1, 0] },
    { id: "d2", kind: "log", label: "snapshot 2", at: [1, 1] },
    { id: "d3", kind: "log", label: "snapshot 3", at: [1, 2] },
  ],
  steps: [
    { say: "Our example of section 3.5.1. The entries write `x=1`, `y=2`, `x=3` and `y=4`, and all nodes have them.",
      do: ["s1", "s2", "s3"].flatMap((id) => [
        { op: "slots" as const, id, cells: log },
        { op: "set" as const, id, lines: ["applied up to 4"] },
      ]) },
    { say: "Earlier, `S1` took a snapshot at index 2. A `fork`-ed child wrote it to the disk, while the parent applied entries 3 and 4.",
      do: [
        { op: "slots", id: "d1", cells: [ok("x=1"), ok("y=2")] },
        { op: "set", id: "d1", lines: ["at index 2"] },
      ] },
    { say: "Each node runs the procedure independently. So `S2` took its snapshot at index 3, and `S3` at index 4.",
      do: [
        { op: "slots", id: "d2", cells: [ok("x=3"), ok("y=2")] },
        { op: "set", id: "d2", lines: ["at index 3"] },
        { op: "slots", id: "d3", cells: [ok("x=3"), ok("y=4")] },
        { op: "set", id: "d3", lines: ["at index 4"] },
      ] },
    { say: "Then the nodes garbage collect the entries that their snapshots contain.",
      do: [
        { op: "slots", id: "s1", cells: [none, none, ok("3"), ok("4")] },
        { op: "slots", id: "s2", cells: [none, none, none, ok("4")] },
        { op: "slots", id: "s3", cells: [none, none, none, none] },
      ] },
    { say: "The first chunk of the snapshot of `S1` becomes corrupted. The value `x=1` is committed, so `S1` cannot discard it.",
      do: [{ op: "slots", id: "d1", cells: [{ label: "x=1", state: "faulty" }, ok("y=2")] }] },
    { say: "`S2` has other bytes in this chunk, because its snapshot is from index 3. The chunk does not fit in the snapshot of `S1`.",
      do: [{ op: "mark", id: "d2", state: "retired" }] },
    { say: "`S3` has no chunk for index 2 either. No node can repair only this chunk.",
      do: [{ op: "mark", id: "d3", state: "retired" }] },
    { say: "So `S1` must get an entire snapshot from another node. A snapshot can be large, and the recovery is slow.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "the whole snapshot" },
        { op: "slots", id: "d1", cells: [ok("x=3"), ok("y=2")] },
        { op: "set", id: "d1", lines: ["at index 3"] },
        { op: "mark", id: "d2", state: "idle" },
        { op: "mark", id: "d3", state: "idle" },
      ] },
  ],
};
export default scene;

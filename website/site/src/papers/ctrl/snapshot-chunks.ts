// Section 3.5.2: the first two cases of the recovery of a snapshot chunk.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const bad = (l: string) => ({ label: l, state: "faulty" as const });
const good = [ok("c1"), ok("c2"), ok("c3")];
const scene: Scene = {
  title: "The log repairs a chunk, or a follower does",
  grid: [3, 2],
  marks: { chosen: "correct" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [1, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [2, 1] },
  ],
  steps: [
    { say: "Our example of section 3.5.2. All nodes have the same snapshot at index 4, here with three chunks, and their logs still have entries 1 to 4.",
      do: [
        { op: "set", id: "s1", lines: ["leader", "log from 1"] },
        { op: "set", id: "s2", lines: ["log from 1"] },
        { op: "set", id: "s3", lines: ["log from 1"] },
        { op: "slots", id: "s1", cells: good },
        { op: "slots", id: "s2", cells: good },
        { op: "slots", id: "s3", cells: good },
      ] },
    { say: "Chunk 2 of the leader is faulty. The storage layer reports the snap-index and the chunk: `⟨4, c2⟩`.",
      do: [{ op: "slots", id: "s1", cells: [ok("c1"), bad("c2"), ok("c3")] }] },
    { say: "Case 1: the log is not garbage collected. The leader makes the snapshot again from entries 1 to 4, with no message.",
      do: [{ op: "slots", id: "s1", cells: good }] },
    { say: "Later a `gc` marker commits, and the nodes garbage collect the log up to 4.",
      do: [
        { op: "set", id: "s1", lines: ["leader", "log from 5"] },
        { op: "set", id: "s2", lines: ["log from 5"] },
        { op: "set", id: "s3", lines: ["log from 5"] },
      ] },
    { say: "Case 2: now chunk 2 of the leader is faulty again, and also chunk 1 of `S3`.",
      do: [
        { op: "slots", id: "s1", cells: [ok("c1"), bad("c2"), ok("c3")] },
        { op: "slots", id: "s3", cells: [bad("c1"), ok("c2"), ok("c3")] },
      ] },
    { say: "The leader repairs its own chunks first. It asks all followers.",
      do: [{ op: "msg", from: "s1", to: ["s2", "s3"], label: "⟨4, c2⟩?" }] },
    { say: "Both followers have a correct chunk 2, and one answer is sufficient. `S3` helps, although another chunk of its snapshot is faulty.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "c2" },
        { op: "msg", from: "s3", to: "s1", label: "c2" },
        { op: "slots", id: "s1", cells: good },
      ] },
    { say: "Then the leader repairs the followers. `S3` reports its faulty chunk.",
      do: [{ op: "msg", from: "s3", to: "s1", label: "faulty: ⟨4, c1⟩" }] },
    { say: "The leader sends the correct chunk.",
      do: [
        { op: "msg", from: "s1", to: "s3", label: "c1" },
        { op: "slots", id: "s3", cells: good },
      ] },
  ],
};
export default scene;

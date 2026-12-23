// Section 3.6, Figure 6: the boxes A to D on one run. The run is our example.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const bad = (l: string) => ({ label: l, state: "faulty" as const });
const none = { label: "", state: "empty" as const };

const scene: Scene = {
  title: "A run through Figure 6",
  grid: [3, 2],
  marks: { chosen: "committed and correct" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [1, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [2, 1] },
  ],
  steps: [
    { say: "Our example for Figure 6: epoch 1, a snapshot at index 4, and a log that starts at index 5. Entries 5 and 6 are committed.",
      do: [
        { op: "slots", id: "s1", cells: [ok("5"), ok("6"), { label: "7" }] },
        { op: "slots", id: "s2", cells: [ok("5"), ok("6"), none] },
        { op: "slots", id: "s3", cells: [ok("5"), ok("6"), none] },
      ] },
    { say: "Boot: each node scans its log and its snapshots. It puts each faulty item in `faulty_chunks` or `faulty_entries`.",
      do: [
        { op: "slots", id: "s1", cells: [ok("5"), bad("6"), bad("7")] },
        { op: "slots", id: "s3", cells: [ok("5"), bad("6"), none] },
        { op: "set", id: "s1", lines: ["⟨4, c2⟩", "⟨1, 6⟩ ⟨1, 7⟩"] },
        { op: "set", id: "s2", lines: ["no fault"] },
        { op: "set", id: "s3", lines: ["⟨4, c2⟩", "⟨1, 6⟩"] },
      ] },
    { say: "The election is the one of the original system. `S1` becomes the leader.",
      do: [{ op: "set", id: "s1", lines: ["leader", "⟨4, c2⟩", "⟨1, 6⟩ ⟨1, 7⟩"] }] },
    { say: "Box A, snapshot recovery: the log below 5 is garbage collected, so the leader queries all followers for the chunk.",
      do: [{ op: "msg", from: "s1", to: ["s2", "s3"], label: "⟨4, c2⟩?" }] },
    { say: "Box B: `S2` has the chunk and sends it. `S3` has the same fault, and it ignores the query.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "chunk c2" },
        { op: "set", id: "s1", lines: ["leader", "⟨1, 6⟩ ⟨1, 7⟩"] },
      ] },
    { say: "Box A, log recovery: the leader queries all followers for its faulty entries. First entry 6.",
      do: [{ op: "msg", from: "s1", to: ["s2", "s3"], label: "⟨1, 6⟩?" }] },
    { say: "Case 1, `have`: the leader fixes entry 6. Case 3, `haveFaulty`: it does nothing with this answer.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "have, entry" },
        { op: "msg", from: "s3", to: "s1", label: "haveFaulty" },
        { op: "slots", id: "s1", cells: [ok("5"), ok("6"), bad("7")] },
        { op: "set", id: "s1", lines: ["leader", "⟨1, 7⟩"] },
      ] },
    { say: "Then entry 7. The leader can send both queries together: here they are apart to show each answer.",
      do: [{ op: "msg", from: "s1", to: ["s2", "s3"], label: "⟨1, 7⟩?" }] },
    { say: "Case 2, `dontHave` from a majority: entry 7 is not committed. The leader truncates its log at index 6.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "dontHave" },
        { op: "msg", from: "s3", to: "s1", label: "dontHave" },
        { op: "slots", id: "s1", cells: [ok("5"), ok("6"), none] },
        { op: "set", id: "s1", lines: ["leader", "no fault"] },
      ] },
    { say: "The two lists of the leader are empty: the leader is fixed. Normal operation starts, box C for the leader and box D for the followers." },
    { say: "Box D: `S3` adds its two lists to its response to the leader.",
      do: [{ op: "msg", from: "s3", to: "s1", label: "⟨4, c2⟩ ⟨1, 6⟩" }] },
    { say: "Box C: the leader adds the chunk and the entry to its next request, and `S3` fixes both.",
      do: [
        { op: "msg", from: "s1", to: "s3", label: "fix c2, entry 6" },
        { op: "slots", id: "s3", cells: [ok("5"), ok("6"), none] },
        { op: "set", id: "s3", lines: ["no fault"] },
      ] },
  ],
};
export default scene;

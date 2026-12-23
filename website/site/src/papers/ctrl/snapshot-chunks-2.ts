// Section 3.5.2, the third case: the leader does not know the snapshot.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const cells = [ok("c1"), ok("c2"), ok("c3")];
const at = (i: number) => [`snapshot at ${i}`];

const scene: Scene = {
  title: "The leader has a newer snapshot",
  grid: [3, 2],
  marks: { chosen: "correct", down: "offline" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [1, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [2, 1] },
  ],
  steps: [
    { say: "Case 3, our example with numbers. All nodes have the snapshot at index 4.",
      do: [
        ...["s1", "s2", "s3"].map((id) => ({ op: "slots" as const, id, cells })),
        { op: "set", id: "s1", lines: ["leader", ...at(4)] },
        { op: "set", id: "s2", lines: at(4) },
        { op: "set", id: "s3", lines: at(4) },
      ] },
    { say: "`S3` goes offline for a long time.",
      do: [{ op: "mark", id: "s3", state: "down" }] },
    { say: "The leader and `S2` replace the snapshot with an advanced one, at index 9.",
      do: [
        { op: "set", id: "s1", lines: ["leader", ...at(9)] },
        { op: "set", id: "s2", lines: at(9) },
      ] },
    { say: "`S3` comes back, and chunk 1 of its old snapshot is faulty.",
      do: [
        { op: "mark", id: "s3", state: "idle" },
        { op: "slots", id: "s3", cells: [{ label: "c1", state: "faulty" }, ok("c2"), ok("c3")] },
      ] },
    { say: "`S3` asks for a chunk of the snapshot at index 4. The leader does not know this snapshot any more.",
      do: [{ op: "msg", from: "s3", to: "s1", label: "faulty: ⟨4, c1⟩" }] },
    { say: "So the leader sends the full advanced snapshot, and `S3` installs it.",
      do: [
        { op: "msg", from: "s1", to: "s3", label: "full snapshot at 9" },
        { op: "set", id: "s3", lines: at(9) },
        { op: "slots", id: "s3", cells },
      ] },
  ],
};
export default scene;

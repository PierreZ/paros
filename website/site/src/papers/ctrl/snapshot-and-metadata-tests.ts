// Section 5.1.2: the example S1:t, S2:g, S3:l. The paper gives the states and the
// order of the repair; the number of entries is our choice.
import type { Scene } from "../../papers";

const none = { label: "", state: "empty" as const };
const ok = (l: string) => ({ label: l, state: "chosen" as const });
const bad = (l: string) => ({ label: l, state: "faulty" as const });
const three = [ok("1"), ok("2"), ok("3")];

const scene: Scene = {
  title: "Three nodes in three states",
  grid: [2, 2],
  marks: { chosen: "correct" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [1, 1] },
  ],
  steps: [
    { say: "The example `⟨S1:t, S2:g, S3:l⟩` of section 5.1.2, drawn with three entries (our choice). `S1` took the snapshot `t` and still has its log.",
      do: [
        { op: "set", id: "s1", lines: ["state t"] },
        { op: "slots", id: "s1", cells: [...three, ok("t")] },
      ] },
    { say: "`S2` took the snapshot and garbage collected its log: state `g`.",
      do: [
        { op: "set", id: "s2", lines: ["state g"] },
        { op: "slots", id: "s2", cells: [none, none, none, ok("g")] },
      ] },
    { say: "`S3` has only its log: state `l`.",
      do: [
        { op: "set", id: "s3", lines: ["state l"] },
        { op: "slots", id: "s3", cells: [...three, none] },
      ] },
    { say: "The test corrupts the snapshot and a few entries before it on `S1`, and the snapshot on `S2`. No node has a correct snapshot now.",
      do: [
        { op: "slots", id: "s1", cells: [ok("1"), bad("2"), bad("3"), bad("t")] },
        { op: "slots", id: "s2", cells: [none, none, none, bad("g")] },
      ] },
    { say: "`S1` becomes the leader. It fixes its log first, and it needs `S3` for this.",
      do: [
        { op: "set", id: "s1", lines: ["state t", "leader"] },
        { op: "msg", from: "s1", to: "s3", label: "entries 2, 3 ?" },
      ] },
    { say: "`S3` has the entries, and the log of `S1` is correct again.",
      do: [
        { op: "msg", from: "s3", to: "s1", label: "have 2, 3" },
        { op: "slots", id: "s1", cells: [...three, bad("t")] },
      ] },
    { say: "Now `S1` recovers its snapshot `t` locally from its own log. No message is necessary.",
      do: [{ op: "slots", id: "s1", cells: [...three, ok("t")] }] },
    { say: "`S1` fixes the snapshot `g` on `S2`.",
      do: [
        { op: "msg", from: "s1", to: "s2", label: "snapshot" },
        { op: "slots", id: "s2", cells: [none, none, none, ok("g")] },
      ] },
    { say: "`S1` also installs the snapshot on `S3`, which had none.",
      do: [
        { op: "msg", from: "s1", to: "s3", label: "snapshot" },
        { op: "set", id: "s3", lines: ["has it too"] },
        { op: "slots", id: "s3", cells: [...three, ok("t")] },
      ] },
  ],
};
export default scene;

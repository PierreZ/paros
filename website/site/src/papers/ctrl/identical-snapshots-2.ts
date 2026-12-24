// Section 3.5.1: the same procedure with the followers, which Figure 5 does not show.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const none = { label: "", state: "empty" as const };
const S = [ok("1"), ok("S")];
const G = [...S, ok("G")];
const done = [none, none, ok("G")];

const scene: Scene = {
  title: "Each node applies the marker at its own time",
  grid: [3, 2],
  marks: { chosen: "committed" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [1, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [2, 1] },
  ],
  steps: [
    { say: "Our example with the followers, which Figure 5 does not show. The leader `S1` puts the marker `snap` after entry 1.",
      do: [
        { op: "set", id: "s1", lines: ["leader"] },
        { op: "slots", id: "s1", cells: [ok("1"), { label: "S" }] },
        { op: "slots", id: "s2", cells: [ok("1")] },
        { op: "slots", id: "s3", cells: [ok("1")] },
      ] },
    { say: "The marker is a small entry, and it is replicated as each other entry. No snapshot goes over the network.",
      do: [
        { op: "msg", from: "s1", to: ["s2", "s3"], label: "snap" },
        { op: "slots", id: "s2", cells: [ok("1"), { label: "S" }] },
        { op: "slots", id: "s3", cells: [ok("1"), { label: "S" }] },
      ] },
    { say: "The marker commits. Now all nodes will see it at the same log index.",
      do: [
        { op: "slots", id: "s1", cells: S },
        { op: "slots", id: "s2", cells: S },
        { op: "slots", id: "s3", cells: S },
      ] },
    { say: "`S1` and `S2` apply the marker and take the snapshot. `S3` is slow and has not applied it yet.",
      do: [
        { op: "set", id: "s1", lines: ["leader", "snapshot: 1"] },
        { op: "set", id: "s2", lines: ["snapshot: 1"] },
        { op: "set", id: "s3", lines: ["slow"] },
      ] },
    { say: "`S2` tells the leader. With itself, the leader has a majority, two of three.",
      do: [{ op: "msg", from: "s2", to: "s1", label: "snapshot taken" }] },
    { say: "So the leader appends the marker `gc` for this index.",
      do: [
        { op: "msg", from: "s1", to: ["s2", "s3"], label: "gc" },
        { op: "slots", id: "s1", cells: [...S, { label: "G" }] },
        { op: "slots", id: "s2", cells: [...S, { label: "G" }] },
        { op: "slots", id: "s3", cells: [...S, { label: "G" }] },
      ] },
    { say: "The marker commits. `S1` and `S2` apply `gc` and garbage collect their logs.",
      do: [
        { op: "slots", id: "s1", cells: done },
        { op: "slots", id: "s2", cells: done },
        { op: "slots", id: "s3", cells: G },
      ] },
    { say: "`S3` applies `snap` later, but at the same index. Its snapshot is identical, and only then does it apply `gc`.",
      do: [
        { op: "set", id: "s3", lines: ["snapshot: 1"] },
        { op: "slots", id: "s3", cells: done },
      ] },
  ],
};
export default scene;

// Section 3.5.1, the fourth paragraph: the naive way to identical snapshots.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });

const scene: Scene = {
  title: "The naive way: the snapshot is a log entry",
  grid: [3, 3],
  marks: { chosen: "committed" },
  actors: [
    { id: "c", kind: "client", label: "client", at: [1, 0] },
    { id: "s1", kind: "server", label: "S1", at: [1, 1] },
    { id: "s2", kind: "server", label: "S2", at: [0, 2] },
    { id: "s3", kind: "server", label: "S3", at: [2, 2] },
  ],
  steps: [
    { say: "Our example of the naive approach of section 3.5.1. The leader `S1` produces the snapshot.",
      do: [
        { op: "set", id: "s1", lines: ["leader", "makes a snapshot"] },
        { op: "slots", id: "s1", cells: [ok("1"), ok("2")] },
        { op: "slots", id: "s2", cells: [ok("1"), ok("2")] },
        { op: "slots", id: "s3", cells: [ok("1"), ok("2")] },
      ] },
    { say: "It inserts the snapshot into the log as one more entry.",
      do: [
        { op: "set", id: "s1", lines: ["leader"] },
        { op: "slots", id: "s1", cells: [ok("1"), ok("2"), { label: "snap" }] },
      ] },
    { say: "It replicates the entry. The snapshot can be huge, and each follower gets all of it: this wastes network bandwidth.",
      do: [{ op: "msg", from: "s1", to: ["s2", "s3"], label: "the whole snapshot" }] },
    { say: "A client sends a command in this time. The command must wait until the snapshot commits.",
      do: [
        { op: "msg", from: "c", to: "s1", label: "command" },
        { op: "set", id: "c", lines: ["waits"] },
      ] },
    { say: "The followers have the entry now, and it commits. All snapshots are identical.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "ok" },
        { op: "msg", from: "s3", to: "s1", label: "ok" },
        { op: "slots", id: "s1", cells: [ok("1"), ok("2"), ok("snap")] },
        { op: "slots", id: "s2", cells: [ok("1"), ok("2"), ok("snap")] },
        { op: "slots", id: "s3", cells: [ok("1"), ok("2"), ok("snap")] },
      ] },
    { say: "Only now can the leader replicate the command of the client.",
      do: [
        { op: "msg", from: "s1", to: ["s2", "s3"], label: "command" },
        { op: "slots", id: "s1", cells: [ok("1"), ok("2"), ok("snap"), { label: "4" }] },
        { op: "slots", id: "s2", cells: [ok("1"), ok("2"), ok("snap"), { label: "4" }] },
        { op: "slots", id: "s3", cells: [ok("1"), ok("2"), ok("snap"), { label: "4" }] },
      ] },
  ],
};
export default scene;

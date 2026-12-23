// Section 6, "Dynamo-Style Quorums": a committed update of Cassandra is repaired.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A faulty node asks the other nodes itself",
  grid: [3, 4],
  marks: { chosen: "has the update" },
  actors: [
    { id: "c", kind: "client", label: "client", at: [1, 0] },
    { id: "s1", kind: "server", label: "S1", at: [1, 1] },
    { id: "s2", kind: "server", label: "S2", at: [0, 2] },
    { id: "s3", kind: "server", label: "S3", at: [1, 3] },
    { id: "s4", kind: "server", label: "S4", at: [2, 2] },
  ],
  steps: [
    { say: "Our example for section 6: four nodes in a ring. `S2`, `S3` and `S4` are responsible for the key `K`, so N = 3.",
      do: ["s2", "s3", "s4"].map((id) => ({ op: "set" as const, id, lines: ["no K"] })) },
    { say: "A client writes `K = v` with W = 2. `S1` is the coordinator of this request.",
      do: [
        { op: "msg", from: "c", to: "s1", label: "K = v, W = 2" },
        { op: "set", id: "s1", lines: ["coordinator"] },
      ] },
    { say: "The coordinator assigns the timestamp 7 and replicates the update. The copy to `S4` is lost.",
      do: [
        { op: "msg", from: "s1", to: ["s2", "s3"], label: "K = v, time 7" },
        { op: "msg", from: "s1", to: "s4", label: "K = v, time 7", lost: true },
        ...["s2", "s3"].flatMap((id) => [
          { op: "set" as const, id, lines: ["time 7"] },
          { op: "slots" as const, id, cells: [{ label: "K = v" }] },
          { op: "mark" as const, id, state: "chosen" as const },
        ]),
      ] },
    { say: "Two nodes persisted the update, so W is reached. The coordinator acknowledges the client.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "ok" },
        { op: "msg", from: "s3", to: "s1", label: "ok" },
      ] },
    { do: [{ op: "msg", from: "s1", to: "c", label: "acknowledged" }] },
    { say: "The value at `S3` becomes corrupted. The identifier, the key `K` and the timestamp 7, is stored apart and survives.",
      do: [
        { op: "slots", id: "s3", cells: [{ label: "K = ?", state: "faulty" }] },
        { op: "mark", id: "s3", state: "idle" },
      ] },
    { say: "There is no leader to ask. `S3` itself queries the other nodes that are responsible for `K`.",
      do: [{ op: "msg", from: "s3", to: ["s2", "s4"], label: "⟨K, 7⟩?" }] },
    { say: "`S4` answers first: it does not have the update. One answer proves nothing, because `S3` must hear from N − W + 1 = 2 other nodes.",
      do: [{ op: "msg", from: "s4", to: "s3", label: "do not have it" }] },
    { say: "`S2` has the correct data for this key and this timestamp. `S3` fixes its copy.",
      do: [
        { op: "msg", from: "s2", to: "s3", label: "K = v, time 7" },
        { op: "slots", id: "s3", cells: [{ label: "K = v" }] },
        { op: "mark", id: "s3", state: "chosen" },
      ] },
  ],
};
export default scene;

// Section 4.2, "ZooKeeper": the recovery in Phase 1 and Phase 2 of ZAB.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const bad = (l: string) => ({ label: l, state: "faulty" as const });
const log = [ok("1"), ok("2"), ok("3")];

const scene: Scene = {
  title: "ZooKeeper: the messages of the two phases",
  grid: [3, 2],
  marks: { chosen: "committed" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [1, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [2, 1] },
  ],
  steps: [
    { say: "Our example of section 4.2. `S1` is the leader and its entry 2 is faulty, and entry 1 of `S3` is faulty.",
      do: [
        { op: "set", id: "s1", lines: ["leader", "Phase 1"] },
        { op: "slots", id: "s1", cells: [ok("1"), bad("2"), ok("3")] },
        { op: "slots", id: "s2", cells: log },
        { op: "slots", id: "s3", cells: [bad("1"), ok("2"), ok("3")] },
      ] },
    { say: "Phase 1: the followers find the leader and connect to it. In CTRL they also send what is faulty in their data.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "no fault" },
        { op: "msg", from: "s3", to: "s1", label: "faulty: zxid of 1" },
        { op: "set", id: "s1", lines: ["leader", "Phase 1", "S3 needs 1"] },
      ] },
    { say: "The leader heard from a majority, so it sends the message `newEpoch`. In CTRL the message also says what is faulty at the leader.",
      do: [{ op: "msg", from: "s1", to: ["s2", "s3"], label: "newEpoch + zxid 2" }] },
    { say: "The followers have entry 2, and the leader repairs it. It does not go to Phase 2 before its data is fixed.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "entry 2" },
        { op: "msg", from: "s3", to: "s1", label: "entry 2" },
        { op: "slots", id: "s1", cells: log },
      ] },
    { say: "Phase 2: the leader synchronizes the followers. In CTRL it also sends the correct data for their faults.",
      do: [
        { op: "set", id: "s1", lines: ["leader", "Phase 2"] },
        { op: "msg", from: "s1", to: "s2", label: "synchronize" },
        { op: "msg", from: "s1", to: "s3", label: "synchronize + 1" },
        { op: "slots", id: "s3", cells: log },
      ] },
  ],
};
export default scene;

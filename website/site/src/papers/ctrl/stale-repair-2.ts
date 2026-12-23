// Section 1: "a faulty node has to query at least R (read quorum) other nodes".
// The same nodes as stale-repair.ts, our example.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The same repair, with a read quorum",
  grid: [4, 2],
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [1, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [1, 1] },
    { id: "s4", kind: "server", label: "S4", at: [2, 1] },
    { id: "s5", kind: "server", label: "S5", at: [3, 1] },
  ],
  steps: [
    { say: "Our example again: the copy of `S1` is faulty, `S2` and `S3` are down, and `S4` and `S5` are stale.",
      do: [
        { op: "slots", id: "s1", cells: [{ label: "v2", state: "faulty" }] },
        { op: "slots", id: "s2", cells: [{ label: "v2", state: "chosen" }] },
        { op: "slots", id: "s3", cells: [{ label: "v2", state: "chosen" }] },
        { op: "slots", id: "s4", cells: [{ label: "v1" }] },
        { op: "slots", id: "s5", cells: [{ label: "v1" }] },
        { op: "mark", id: "s2", state: "down" },
        { op: "mark", id: "s3", state: "down" },
      ] },
    { say: "`S1` knows the protocol: a value is safe only when `R = 3` nodes answered. It asks all other nodes.",
      do: [
        { op: "msg", from: "s1", to: ["s4", "s5"], label: "your copy?" },
        { op: "msg", from: "s1", to: ["s2", "s3"], label: "your copy?", lost: true },
      ] },
    { say: "Two answers are not a read quorum. `S1` keeps its copy marked as faulty and waits.",
      do: [
        { op: "msg", from: "s4", to: "s1", label: "v1" },
        { op: "msg", from: "s5", to: "s1", label: "v1" },
        { op: "set", id: "s1", lines: ["2 of 3 answers"] },
      ] },
    { say: "`S2` comes back, and `S1` asks it again.",
      do: [
        { op: "mark", id: "s2", state: "idle" },
        { op: "msg", from: "s1", to: "s2", label: "your copy?" },
      ] },
    { say: "The third answer has `v2`. Any three other nodes include one that stored `v2`, so `S1` cannot miss it.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "v2" },
        { op: "set", id: "s1", lines: ["3 of 3 answers"] },
        { op: "lit", set: "R", ids: ["s2", "s4", "s5"], title: "R other nodes" },
      ] },
    { say: "`S1` takes the newest value of the three answers. The repair is correct.",
      do: [{ op: "slots", id: "s1", cells: [{ label: "v2", state: "chosen" }] }] },
  ],
};
export default scene;

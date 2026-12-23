// Section 2.3, "Crash", with the logs of Figure 1 (i).
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const bad = (l: string) => ({ label: l, state: "faulty" as const });
const full = [ok("1"), ok("2"), ok("3")];

const scene: Scene = {
  title: "One fault, and the system stops",
  grid: [1, 5],
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [0, 2] },
    { id: "s4", kind: "server", label: "S4", at: [0, 3] },
    { id: "s5", kind: "server", label: "S5", at: [0, 4] },
  ],
  steps: [
    { say: "Figure 1 (i): entry 1 is faulty on the disk of `S1`. `S4` and `S5` are down for another reason.",
      do: [
        { op: "slots", id: "s1", cells: [bad("1"), ok("2"), ok("3")] },
        { op: "slots", id: "s2", cells: full },
        { op: "slots", id: "s3", cells: full },
        { op: "slots", id: "s4", cells: full },
        { op: "slots", id: "s5", cells: full },
        { op: "mark", id: "s4", state: "down" },
        { op: "mark", id: "s5", state: "down" },
      ] },
    { say: "Three of five nodes are up, and this is a majority.",
      do: [{ op: "lit", set: "M", ids: ["s1", "s2", "s3"], title: "a majority" }] },
    { say: "`S1` reads its log, finds the bad checksum and crashes. Two nodes are left, and the system is unavailable.",
      do: [
        { op: "lit", set: "M", ids: null },
        { op: "mark", id: "s1", state: "down" },
      ] },
    { say: "`S1` starts again.",
      do: [{ op: "mark", id: "s1", state: "idle" }, { op: "set", id: "s1", lines: ["restarts"] }] },
    { say: "The fault is still on the disk. `S1` reads entry 1 and crashes again, until a manual intervention.",
      do: [{ op: "mark", id: "s1", state: "down" }, { op: "set", id: "s1", lines: ["same fault"] }] },
  ],
};
export default scene;

// Section 2.3, "MarkNonVoting": the availability problem, with the logs of
// Figure 1 (i).
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const bad = (l: string) => ({ label: l, state: "faulty" as const });
const full = [ok("1"), ok("2"), ok("3")];
const none = { label: "", state: "empty" as const };

const scene: Scene = {
  title: "A node that cannot vote",
  grid: [1, 5],
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [0, 2] },
    { id: "s4", kind: "server", label: "S4", at: [0, 3] },
    { id: "s5", kind: "server", label: "S5", at: [0, 4] },
  ],
  steps: [
    { say: "Figure 1 (i): only a majority of the nodes is up, and entry 1 is faulty on `S1`.",
      do: [
        { op: "slots", id: "s1", cells: [bad("1"), ok("2"), ok("3")] },
        { op: "slots", id: "s2", cells: full },
        { op: "slots", id: "s3", cells: full },
        { op: "slots", id: "s4", cells: full },
        { op: "slots", id: "s5", cells: full },
        { op: "mark", id: "s4", state: "down" },
        { op: "mark", id: "s5", state: "down" },
      ] },
    { say: "`S1` finds the fault, deletes all its data and marks itself as non-voting.",
      do: [
        { op: "slots", id: "s1", cells: [none, none, none] },
        { op: "set", id: "s1", lines: ["non-voting"] },
      ] },
    { say: "An election needs three votes, and only `S2` and `S3` can vote. They cannot elect a leader.",
      do: [{ op: "lit", set: "V", ids: ["s2", "s3"], title: "2 votes, 3 needed" }] },
  ],
};
export default scene;

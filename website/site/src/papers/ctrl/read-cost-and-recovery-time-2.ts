// Section 5.2, "Fast Log Recovery": 30K entries, and the first one is corrupted on one node.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const none = { label: "", state: "empty" as const };
const full = [ok("1"), ok("2"), ok("…"), ok("30K")];
const hit = [{ label: "1", state: "faulty" as const }, ok("2"), ok("…"), ok("30K")];

const scene: Scene = {
  title: "One faulty entry of 30,000",
  grid: [2, 2],
  actors: [
    { id: "ol", kind: "server", label: "leader", at: [0, 0] },
    { id: "cl", kind: "server", label: "leader", at: [1, 0] },
    { id: "of", kind: "server", label: "node", at: [0, 1] },
    { id: "cf", kind: "server", label: "node", at: [1, 1] },
  ],
  groups: [
    { id: "o", title: "original", members: ["ol", "of"] },
    { id: "c", title: "CTRL", members: ["cl", "cf"] },
  ],
  steps: [
    { say: "The experiment of section 5.2, in LogCabin: 30K log entries of 1K each. The drawing shows the leader and one other node.",
      do: ["ol", "of", "cl", "cf"].map((id) => ({ op: "slots" as const, id, cells: full })) },
    { say: "The first entry is corrupted on one node.",
      do: [{ op: "slots", id: "of", cells: hit }, { op: "slots", id: "cf", cells: hit }] },
    { say: "The original node detects the corruption, and truncates all entries. The CTRL node keeps all the others.",
      do: [{ op: "slots", id: "of", cells: [none, none, none, none] }] },
    { say: "The original leader transfers all entries again. The CTRL leader fixes only the faulty entry.",
      do: [
        { op: "msg", from: "ol", to: "of", label: "all entries" },
        { op: "msg", from: "cl", to: "cf", label: "entry 1" },
        { op: "slots", id: "of", cells: full },
        { op: "slots", id: "cf", cells: full },
      ] },
    { say: "The original repair takes 1.24 seconds and transfers 32 MB. The CTRL repair takes 1.2 ms and transfers 7 KB.",
      do: [
        { op: "set", id: "of", lines: ["1.24 s", "32 MB"] },
        { op: "set", id: "cf", lines: ["1.2 ms", "7 KB"] },
      ] },
  ],
};
export default scene;

// Figure 9 of the paper, with its times measured from the figure. The paper
// leaves the reason to the reader: the steps are our reading.
import type { TimelineScene } from "../../papers";

const scene: TimelineScene = {
  kind: "timeline",
  title: "An execution with no linearization",
  lanes: [
    { id: "c1", label: "client c1" },
    { id: "c2", label: "client c2" },
    { id: "c3", label: "client c3" },
  ],
  marks: { wrong: "does not fit" },
  spans: [
    { id: "a0", lane: "c1", from: 0, to: 4, label: "w(0)" },
    { id: "r1", lane: "c1", from: 8, to: 12, label: "r() → 1" },
    { id: "w1", lane: "c2", from: 6, to: 22, label: "w(1) → OK" },
    { id: "b0", lane: "c3", from: 16, to: 20, label: "w(0)" },
    { id: "r2", lane: "c2", from: 26, to: 30, label: "r() → 1" },
  ],
  steps: [
    { say: "Figure 9 of the paper: no choice of points fits. The paper leaves the reason to the reader, so the next steps are our reading." },
    { say: "The first read of 1 ends at this pin. So the point of `w(1)` is before the pin.",
      do: [{ op: "pin", id: "r1", at: 12, label: "w(1) is done" }] },
    { say: "Client `c3` starts its `w(0)` after that. So the register goes from 1 to 0.",
      do: [{ op: "pin", id: "b0", at: 18, label: "1 becomes 0" }] },
    { say: "The last read starts after this write ended, and no other write is open. It must give 0, but it gave 1.",
      do: [{ op: "pin", id: "r2", at: 28, label: "must give 0" }, { op: "mark", id: "r2", state: "wrong" }] },
  ],
};
export default scene;

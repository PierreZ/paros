// The case "x and y are both writes" of the proof in section 3.5. The entries,
// the times and the write z are our example.
import type { TimelineScene } from "../../papers";

const scene: TimelineScene = {
  kind: "timeline",
  title: "A write, then a write",
  lanes: [
    { id: "c1", label: "client c1" },
    { id: "c2", label: "client c2", hidden: true },
    { id: "c3", label: "client c3" },
    { id: "log", label: "log entries, each from when it is chosen" },
  ],
  spans: [
    { id: "x", lane: "c1", from: 5, to: 11, label: "write x", hidden: true },
    { id: "y", lane: "c2", from: 15, to: 22, label: "write y" },
    { id: "z", lane: "c3", from: 6, to: 13, label: "write z", hidden: true },
    { id: "e0", lane: "log", from: 2, to: 24, label: "entry 0" },
    { id: "e1", lane: "log", from: 7, to: 24, label: "entry 1 = z", hidden: true },
    { id: "e2", lane: "log", from: 9, to: 24, label: "entry 2 = x", hidden: true },
    { id: "e3", lane: "log", from: 18, to: 24, label: "entry 3 = y", hidden: true },
  ],
  steps: [
    { say: "Our example. Entry 0 of the log is chosen, and a chosen entry keeps its command." },
    { say: "Client `c1` begins the write `x`, and `c3` begins the write `z`. The two overlap.",
      do: [{ op: "show", id: ["x", "z"] }, { op: "pin", id: "x", at: 5, label: "begins" }] },
    { say: "Entry 1 chooses `z`, then entry 2 chooses `x`. So the index of `x` is `i = 2`.",
      do: [{ op: "show", id: ["e1", "e2"] }] },
    { say: "The write `x` ends. A replica executed entries 0, 1 and 2 in log order before this, so all three are chosen.",
      do: [{ op: "pin", id: "x", at: 11, label: "ends" }] },
    { say: "Now `c2` begins the write `y`. Entries 0, 1 and 2 are chosen already, and each entry can choose only one command.",
      do: [{ op: "show", id: "c2" }, { op: "link", from: "x", to: "y", label: "x ends before y begins" }] },
    { say: "So `y` gets a later entry, here entry 3. The result is `i = 2 < j = 3`.",
      do: [{ op: "show", id: "e3" }] },
    { say: "The claim says nothing of `x` and `z`: they overlap. The write `z` began after `x` and has a smaller index, and this is correct.",
      do: [{ op: "pin", id: "z", at: 6, label: "begins after x" }] },
  ],
};
export default scene;

// The case "x is a read and y is a write" of the proof in section 3.5. The
// entries and the times are our example.
import type { TimelineScene } from "../../papers";

const scene: TimelineScene = {
  kind: "timeline",
  title: "A read, then a write",
  lanes: [
    { id: "c1", label: "client c1" },
    { id: "c2", label: "client c2", hidden: true },
    { id: "log", label: "log entries, each from when it is chosen" },
  ],
  spans: [
    { id: "x", lane: "c1", from: 7, to: 12, label: "read x", hidden: true },
    { id: "y", lane: "c2", from: 15, to: 22, label: "write y" },
    { id: "e0", lane: "log", from: 1, to: 24, label: "entry 0" },
    { id: "e1", lane: "log", from: 3, to: 24, label: "entry 1" },
    { id: "e2", lane: "log", from: 5, to: 24, label: "entry 2" },
    { id: "e3", lane: "log", from: 18, to: 24, label: "entry 3 = y", hidden: true },
  ],
  steps: [
    { say: "Our example. Entries 0, 1 and 2 of the log are chosen." },
    { say: "Client `c1` begins the read `x`. It reads from entry 2, so `i = 2`.", do: [{ op: "show", id: "x" }] },
    { say: "The read ends. A replica executed entry 2, so all entries up to 2 are chosen.",
      do: [{ op: "pin", id: "x", at: 12, label: "ends" }] },
    { say: "Now `c2` begins the write `y`. The case is the same as before: `y` cannot be chosen in entries 0, 1 or 2.",
      do: [{ op: "show", id: "c2" }, { op: "link", from: "x", to: "y", label: "x ends before y begins" }] },
    { say: "Entry 3 chooses `y`. The result is `i = 2 < j = 3`.", do: [{ op: "show", id: "e3" }] },
  ],
};
export default scene;

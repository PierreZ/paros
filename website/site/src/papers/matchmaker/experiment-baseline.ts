// The baseline of section 7.1: horizontal reconfiguration with α = 8 (section
// 6, Figure 8). The slot numbers are an example.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Horizontal reconfiguration with α = 8",
  grid: [3, 3],
  actors: [
    { id: "c", kind: "client", label: "8 clients", at: [1, 0] },
    { id: "p", kind: "leader", label: "leader", at: [1, 1] },
    { id: "n", kind: "acceptor", label: "N", at: [0, 2] },
    { id: "q", kind: "acceptor", label: "N'", at: [2, 2] },
  ],
  steps: [
    { say: "Our example, with the `α = 8` of the paper. Each client waits for its answer before it writes again, so 8 clients have at most 8 open writes.",
      do: [{ op: "msg", from: "c", to: "p", label: "8 writes" }, { op: "set", id: "p", lines: ["α = 8"] }, { op: "set", id: "n", lines: ["in use"] }] },
    { say: "The leader can have at most α unchosen commands. With `α = 8`, no write waits for that limit.",
      do: [{ op: "msg", from: "p", to: "n", label: "Phase2A, slots 0-7" }, { op: "slots", id: "p", cells: [{ label: "0-7 writes", state: "pending" }] }] },
    { do: [{ op: "msg", from: "n", to: "p", label: "Phase2B" }, { op: "slots", id: "p", cells: [{ label: "0-7 writes", state: "chosen" }] }] },
    { say: "To reconfigure, the leader gets the new set `N'` chosen in the log. Here this is slot 8.",
      do: [{ op: "msg", from: "p", to: "n", label: "Phase2A, slot 8: N'" }, { op: "slots", id: "p", cells: [{ label: "0-7 writes", state: "chosen" }, { label: "8 N'", state: "pending" }] }] },
    { do: [{ op: "msg", from: "n", to: "p", label: "Phase2B" }, { op: "slots", id: "p", cells: [{ label: "0-7 writes", state: "chosen" }, { label: "8 N'", state: "chosen" }] }] },
    { say: "The slots before `8 + α` still use the old set `N`. The clients fill them with their writes.",
      do: [{ op: "msg", from: "p", to: "n", label: "Phase2A, slots 9-15" }, { op: "slots", id: "p", cells: [{ label: "0-7 writes", state: "chosen" }, { label: "8 N'", state: "chosen" }, { label: "9-15 writes", state: "pending" }] }] },
    { do: [{ op: "msg", from: "n", to: "p", label: "Phase2B" }, { op: "slots", id: "p", cells: [{ label: "0-7 writes", state: "chosen" }, { label: "8 N'", state: "chosen" }, { label: "9-15 writes", state: "chosen" }] }] },
    { say: "Slot 16 is the first slot on `N'`. The clients saw no pause.",
      do: [{ op: "msg", from: "p", to: "q", label: "Phase2A, slot 16" }, { op: "mark", id: "q", state: "new" }, { op: "set", id: "q", lines: ["in use"] }, { op: "set", id: "n", lines: ["slots 0-15"] },
        { op: "slots", id: "p", cells: [{ label: "0-7 writes", state: "chosen" }, { label: "8 N'", state: "chosen" }, { label: "9-15 writes", state: "chosen" }, { label: "16 write", state: "pending" }] }] },
  ],
};
export default scene;

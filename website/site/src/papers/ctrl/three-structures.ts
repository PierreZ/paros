// Section 2.2, second and third paragraphs: the log, the snapshot and the
// metainfo of one node. The indexes are our example.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const bad = (l: string) => ({ label: l, state: "faulty" as const });

const scene: Scene = {
  title: "The three structures of one node",
  grid: [3, 2],
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [1, 0] },
    { id: "m", kind: "log", label: "metainfo", at: [0, 1] },
    { id: "s", kind: "log", label: "snapshot", at: [1, 1] },
    { id: "l", kind: "log", label: "log", at: [2, 1] },
  ],
  groups: [{ id: "D", title: "the disk of S1", members: ["m", "s", "l"] }],
  steps: [
    { say: "Our example of section 2.2: `S1` has committed entries 1, 2 and 3 in its log. The state machine is in memory.",
      do: [
        { op: "set", id: "s1", lines: ["in memory:", "state at 3"] },
        { op: "slots", id: "l", cells: [ok("1"), ok("2"), ok("3")] },
        { op: "set", id: "m", lines: ["start: 1"] },
        { op: "set", id: "s", lines: ["none"] },
      ] },
    { say: "The log can grow until the disk is full. So the node periodically writes a snapshot of the state machine to its disk.",
      do: [
        { op: "msg", from: "s1", to: "s", label: "write state" },
        { op: "set", id: "s", lines: ["state at 3"] },
      ] },
    { say: "Now the entries that the snapshot contains can go. The metainfo records where the log starts.",
      do: [
        { op: "slots", id: "l", cells: [{ label: "", state: "empty" }] },
        { op: "set", id: "m", lines: ["start: 4"] },
      ] },
    { say: "New entries 4 and 5 go in the log.",
      do: [
        { op: "msg", from: "s1", to: "l", label: "append 4, 5" },
        { op: "slots", id: "l", cells: [ok("4"), ok("5")] },
        { op: "set", id: "s1", lines: ["in memory:", "state at 5"] },
      ] },
    { say: "The node crashes. The state in memory is gone.",
      do: [{ op: "mark", id: "s1", state: "down" }, { op: "set", id: "s1", lines: ["in memory:", "nothing"] }] },
    { say: "It restarts, and reads its critical metadata from the metainfo.",
      do: [
        { op: "mark", id: "s1", state: "idle" },
        { op: "msg", from: "m", to: "s1", label: "start: 4" },
      ] },
    { say: "It loads the latest snapshot and then applies the log.",
      do: [
        { op: "msg", from: "s", to: "s1", label: "state at 3" },
        { op: "msg", from: "l", to: "s1", label: "4, 5" },
        { op: "set", id: "s1", lines: ["in memory:", "state at 5"] },
      ] },
    { say: "A storage fault can corrupt each of the three structures.",
      do: [
        { op: "set", id: "m", lines: [] },
        { op: "set", id: "s", lines: [] },
        { op: "slots", id: "m", cells: [bad("start")] },
        { op: "slots", id: "s", cells: [bad("state")] },
        { op: "slots", id: "l", cells: [bad("4"), ok("5")] },
      ] },
  ],
};
export default scene;

// Figures 20 and 21 of the paper. The figures draw no replica: it is our
// reading of "replicas execute commands in log order".
import type { Cell, Scene } from "../../papers";

const LOG = ["a", "b", "", "c", "d", "", "e", "f", "", "g"];
/** The log entries 0 to 9: the commands up to `upTo`, and `fill` in the entries of l3. */
const log = (upTo: number, fill = ""): Cell[] =>
  LOG.map((x, i) => (i <= upTo && x ? { label: `${i}:${x}`, state: "chosen" } : fill && !x ? { label: `${i}:${fill}`, state: "chosen" } : { label: `${i}:·`, state: "empty" }));
const holes = (): Cell[] => log(9).map((c, i) => (LOG[i] ? c : { label: `${i}:·`, state: "hole" }));

const scene: Scene = {
  title: "Three leaders share one log",
  grid: [3, 3], // Row 1 is empty: it leaves room for the labels.
  actors: [
    { id: "l1", kind: "leader", label: "l1", at: [0, 0] },
    { id: "l2", kind: "leader", label: "l2", at: [1, 0] },
    { id: "l3", kind: "leader", label: "l3", at: [2, 0] },
    { id: "r", kind: "replica", label: "r1", at: [1, 2] },
  ],
  marks: { chosen: "executes the full log" },
  steps: [
    { say: "One log, three leaders. The leaders own the log entries in turn.",
      do: [
        { op: "set", id: "l1", lines: ["0, 3, 6, …"] },
        { op: "set", id: "l2", lines: ["1, 4, 7, …"] },
        { op: "set", id: "l3", lines: ["2, 5, 8, …"] },
        { op: "set", id: "r", lines: ["next: 0"] },
        { op: "slots", id: "r", cells: log(-1) },
      ] },
    { say: "Leaders `l1` and `l2` get commands chosen in their entries, and tell the replica.",
      do: [
        { op: "msg", from: "l1", to: "r", label: "0:a, 3:c" },
        { op: "msg", from: "l2", to: "r", label: "1:b, 4:d" },
        { op: "slots", id: "r", cells: log(4) },
      ] },
    { say: "They continue. Leader `l3` is slow, and has no command chosen yet.",
      do: [
        { op: "msg", from: "l1", to: "r", label: "6:e, 9:g" },
        { op: "msg", from: "l2", to: "r", label: "7:f" },
        { op: "slots", id: "r", cells: holes() },
        { op: "set", id: "l3", lines: ["2, 5, 8, …", "slow"] },
      ] },
    { say: "The replica executes `a` and `b`, in log order.",
      do: [{ op: "set", id: "r", lines: ["next: 2"] }] },
    { say: "Entry 2 is a hole. The replica must stop: `c`, `d`, `e`, `f` and `g` are chosen, but they wait.",
      do: [{ op: "set", id: "r", lines: ["next: 2", "blocked"] }] },
    { say: "Leader `l3` sees that it is behind. It fills its empty entries with noops, `n` in the drawing.",
      do: [
        { op: "msg", from: "l3", to: "r", label: "2:n, 5:n, 8:n" },
        { op: "slots", id: "r", cells: log(9, "n") },
        { op: "set", id: "l3", lines: ["2, 5, 8, …", "noops"] },
      ] },
    { say: "The holes are gone. The replica executes the full log.",
      do: [
        { op: "set", id: "r", lines: ["next: 10"] },
        { op: "mark", id: "r", state: "chosen" },
      ] },
  ],
};
export default scene;

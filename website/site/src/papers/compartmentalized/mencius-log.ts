// Figures 20 and 21 of the paper. The figures draw no replica: it is our
// reading of "replicas execute commands in log order". The paper names the leaders
// l1 to l3; here they are p1 to p3, because l is a proxy leader in this part.
import type { Cell, Scene } from "../../papers";

const LOG = ["a", "b", "", "c", "d", "", "e", "f", "", "g"];
/** The log entries 0 to 9: the commands up to `upTo`, and `fill` in the entries of p3.
 * The replica executed the first `done` entries. */
const log = (upTo: number, fill = "", done = 0): Cell[] =>
  LOG.map((x, i) => (i <= upTo && x ? { label: `${i}:${x}`, state: i < done ? "executed" : "chosen" } : fill && !x ? { label: `${i}:${fill}`, state: i < done ? "executed" : "chosen" } : { label: `${i}:·`, state: "empty" }));
const holes = (done = 0): Cell[] => log(9, "", done).map((c, i) => (LOG[i] ? c : { label: `${i}:·`, state: "hole" }));

const scene: Scene = {
  title: "Three leaders share one log",
  grid: [3, 3], // Row 1 is empty: it leaves room for the labels.
  actors: [
    { id: "p1", kind: "leader", label: "p1", at: [0, 0] },
    { id: "p2", kind: "leader", label: "p2", at: [1, 0] },
    { id: "p3", kind: "leader", label: "p3", at: [2, 0] },
    { id: "r1", kind: "replica", label: "r1", at: [1, 2] },
  ],
  steps: [
    { say: "One log, three leaders. The leaders own the log entries in turn.",
      do: [
        { op: "set", id: "p1", lines: ["0, 3, 6, …"] },
        { op: "set", id: "p2", lines: ["1, 4, 7, …"] },
        { op: "set", id: "p3", lines: ["2, 5, 8, …"] },
        { op: "set", id: "r1", lines: ["next: 0"] },
        { op: "slots", id: "r1", cells: log(-1) },
      ] },
    { say: "Leaders `p1` and `p2` get commands chosen in their entries, and tell the replica.",
      do: [
        { op: "msg", from: "p1", to: "r1", label: "0:a, 3:c" },
        { op: "msg", from: "p2", to: "r1", label: "1:b, 4:d" },
        { op: "slots", id: "r1", cells: log(4) },
      ] },
    { say: "They continue. Leader `p3` is slow, and has no command chosen yet.",
      do: [
        { op: "msg", from: "p1", to: "r1", label: "6:e, 9:g" },
        { op: "msg", from: "p2", to: "r1", label: "7:f" },
        { op: "slots", id: "r1", cells: holes() },
        { op: "set", id: "p3", lines: ["2, 5, 8, …", "slow"] },
      ] },
    { say: "The replica executes `a` and `b`, in log order.",
      do: [
        { op: "set", id: "r1", lines: ["next: 2"] },
        { op: "slots", id: "r1", cells: holes(2) },
      ] },
    { say: "Entry 2 is a hole. The replica must stop: `c`, `d`, `e`, `f` and `g` are chosen, but they wait.",
      do: [{ op: "set", id: "r1", lines: ["next: 2", "blocked"] }] },
    { say: "Leader `p3` sees that it is behind. It fills its empty entries with noops, `n` in the drawing.",
      do: [
        { op: "msg", from: "p3", to: "r1", label: "2:n, 5:n, 8:n" },
        { op: "slots", id: "r1", cells: log(9, "n", 2) },
        { op: "set", id: "p3", lines: ["2, 5, 8, …", "noops"] },
      ] },
    { say: "The holes are gone. The replica executes the full log.",
      do: [
        { op: "set", id: "r1", lines: ["next: 10"] },
        { op: "slots", id: "r1", cells: log(9, "n", 10) },
      ] },
  ],
};
export default scene;

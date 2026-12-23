// Section 3.1, "Scale" and "Discussion" (f = 1): six commands, in the log
// entries 0 to 5, spread evenly. A counter is the total for the six commands.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "More proxy leaders, less work each",
  grid: [6, 4],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [2, 0] },
    { id: "p1", kind: "leader", label: "p1", at: [2, 1] },
    { id: "p2", kind: "leader", label: "p2", at: [3, 1], hidden: true },
    { id: "r1", kind: "replica", label: "r1", at: [0, 1] },
    { id: "r2", kind: "replica", label: "r2", at: [1, 1] },
    { id: "l1", kind: "proxy-leader", label: "l1", at: [0, 2] },
    { id: "l2", kind: "proxy-leader", label: "l2", at: [1, 2] },
    { id: "l3", kind: "proxy-leader", label: "l3", at: [2, 2], hidden: true },
    { id: "l4", kind: "proxy-leader", label: "l4", at: [3, 2], hidden: true },
    { id: "l5", kind: "proxy-leader", label: "l5", at: [4, 2], hidden: true },
    { id: "l6", kind: "proxy-leader", label: "l6", at: [5, 2], hidden: true },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 3] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 3] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 3] },
  ],
  steps: [
    { say: "Six commands arrive at the leader, for the log entries 0 to 5.",
      do: [
        { op: "msg", from: "c1", to: "p1", label: "u v w x y z" },
        { op: "set", id: "p1", lines: ["6 in"] },
      ] },
    // v2: meter (p1 and the proxy leaders)
    { say: "The leader handles 2 messages for each command, 12 in total. With two proxy leaders (`f + 1`), each one gets three commands.",
      do: [
        { op: "msg", from: "p1", to: "l1", label: "u w y" },
        { op: "msg", from: "p1", to: "l2", label: "v x z" },
        { op: "set", id: "p1", lines: ["6 × 2", "= 12"] },
        { op: "set", id: "l1", lines: ["u w y"] },
        { op: "set", id: "l2", lines: ["v x z"] },
      ] },
    // v2: hot (l1, l2)
    { say: "One command costs a proxy leader `3f + 4 = 7` messages, so three commands cost 21.",
      do: [
        { op: "msg", from: "l1", to: ["a1", "a2"], label: "Phase2a" },
        { op: "msg", from: "l2", to: ["a2", "a3"], label: "Phase2a" },
      ] },
    { do: [
        { op: "msg", from: "a1", to: "l1", label: "Phase2b" },
        { op: "msg", from: "a2", to: ["l1", "l2"], label: "Phase2b" },
        { op: "msg", from: "a3", to: "l2", label: "Phase2b" },
      ] },
    { do: [
        { op: "msg", from: "l1", to: ["r1", "r2"], label: "chosen" },
        { op: "msg", from: "l2", to: ["r1", "r2"], label: "chosen" },
        { op: "set", id: "l1", lines: ["3 × 7", "= 21"] },
        { op: "set", id: "l2", lines: ["3 × 7", "= 21"] },
      ] },
    { say: "The bottleneck did move. But now we can add proxy leaders.",
      do: [
        { op: "show", id: "l3" },
        { op: "mark", id: "l3", state: "new" },
      ] },
    { say: "With three proxy leaders, each one gets two commands: 14 messages.",
      do: [
        { op: "msg", from: "p1", to: "l1", label: "u x" },
        { op: "msg", from: "p1", to: "l2", label: "v y" },
        { op: "msg", from: "p1", to: "l3", label: "w z" },
        { op: "mark", id: "l3", state: "idle" },
        { op: "set", id: "l1", lines: ["2 × 7", "= 14"] },
        { op: "set", id: "l2", lines: ["2 × 7", "= 14"] },
        { op: "set", id: "l3", lines: ["2 × 7", "= 14"] },
      ] },
    { say: "With six proxy leaders, each one gets one command: 7 messages. The leader still handles 12.",
      do: [
        { op: "show", id: ["l4", "l5", "l6"] },
        { op: "mark", id: "l4", state: "new" },
        { op: "mark", id: "l5", state: "new" },
        { op: "mark", id: "l6", state: "new" },
      ] },
    { do: [
        { op: "msg", from: "p1", to: "l1", label: "u" },
        { op: "msg", from: "p1", to: "l2", label: "v" },
        { op: "msg", from: "p1", to: "l3", label: "w" },
        { op: "msg", from: "p1", to: "l4", label: "x" },
        { op: "msg", from: "p1", to: "l5", label: "y" },
        { op: "msg", from: "p1", to: "l6", label: "z" },
        { op: "mark", id: "l4", state: "idle" },
        { op: "mark", id: "l5", state: "idle" },
        { op: "mark", id: "l6", state: "idle" },
        { op: "set", id: "l1", lines: ["1 × 7", "= 7"] },
        { op: "set", id: "l2", lines: ["1 × 7", "= 7"] },
        { op: "set", id: "l3", lines: ["1 × 7", "= 7"] },
        { op: "set", id: "l4", lines: ["1 × 7", "= 7"] },
        { op: "set", id: "l5", lines: ["1 × 7", "= 7"] },
        { op: "set", id: "l6", lines: ["1 × 7", "= 7"] },
      ] },
    { say: "We cannot do this with leaders. Two leaders can give log entry 6 to two different commands, and the protocol does not permit two sequencers.",
      do: [
        { op: "show", id: "p2" },
        { op: "set", id: "p1", lines: ["6:a"] },
        { op: "set", id: "p2", lines: ["6:b"] },
      ] },
    { say: "One machine fails. The system still works: it survives `f = 1` failure, with two proxy leaders or with six.",
      do: [
        { op: "hide", id: "p2" },
        { op: "mark", id: "l4", state: "down" },
        { op: "set", id: "l4", lines: [] },
      ] },
    { do: [{ op: "msg", from: "p1", to: "l3", label: "6:a" }] },
    { do: [{ op: "msg", from: "l3", to: ["a2", "a3"], label: "Phase2a" }] },
    { say: "With more machines, failures come more often. So a new machine takes the place of the one that failed.",
      do: [
        { op: "mark", id: "l4", state: "new" },
        { op: "set", id: "l4", lines: ["new"] },
      ] },
  ],
};
export default scene;

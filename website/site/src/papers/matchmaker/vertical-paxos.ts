// Section 6, "Vertical Paxos": an external master built with a replicated log
// (the way that the paper discusses), then the matchmakers in its place.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A master with its own log, then matchmakers",
  grid: [3, 4],
  actors: [
    { id: "x2", kind: "log", label: "master 2", at: [0, 0] },
    { id: "x3", kind: "log", label: "master 3", at: [2, 0] },
    { id: "x1", kind: "log", label: "master 1", at: [1, 1] },
    { id: "p", kind: "leader", label: "p1", at: [1, 2] },
    { id: "m1", kind: "matchmaker", label: "m1", at: [0, 3], hidden: true },
    { id: "m2", kind: "matchmaker", label: "m2", at: [1, 3], hidden: true },
    { id: "m3", kind: "matchmaker", label: "m3", at: [2, 3], hidden: true },
  ],
  groups: [
    { id: "X", title: "external master", members: ["x1", "x2", "x3"] },
    { id: "M", title: "matchmakers", members: ["m1", "m2", "m3"], hidden: true },
  ],
  steps: [
    { say: "Vertical Paxos needs an external master for its configurations. In our example, the leader asks it for a new one.",
      do: [{ op: "msg", from: "p", to: "x1", label: "new configuration?" }] },
    { say: "Vertical Paxos does not say how to build an efficient master. One way is state machine replication, with a log of its own.",
      do: [
        { op: "msg", from: "x1", to: ["x2", "x3"], label: "Phase2A" },
        { op: "mark", id: "x2", state: "voted" },
        { op: "mark", id: "x3", state: "voted" },
      ] },
    { do: [
        { op: "msg", from: "x2", to: "x1", label: "Phase2B" },
        { op: "msg", from: "x3", to: "x1", label: "Phase2B" },
      ] },
    { say: "Then the master answers. It is slow and complex, and it needs a reconfiguration protocol for itself.",
      do: [
        { op: "msg", from: "x1", to: "p", label: "round 1: C1" },
        { op: "set", id: "x1", lines: ["who replaces me?"] },
      ] },
    { say: "Matchmaker Paxos puts independent matchmakers in its place. They have no log of commands.",
      do: [
        { op: "mark", id: "X", state: "retired" },
        { op: "show", id: ["M", "m1", "m2", "m3"] },
        { op: "mark", id: "M", state: "new" },
        { op: "set", id: "m1", lines: ["0: C0"] },
        { op: "set", id: "m2", lines: ["0: C0"] },
        { op: "set", id: "m3", lines: ["0: C0"] },
      ] },
    { say: "The leader selects `C1` and asks all of them at once. They do not talk to each other.",
      do: [
        { op: "msg", from: "p", to: ["m1", "m2", "m3"], label: "MatchA(1, C1)" },
        { op: "set", id: "m1", lines: ["0: C0", "1: C1"] },
        { op: "set", id: "m2", lines: ["0: C0", "1: C1"] },
        { op: "set", id: "m3", lines: ["0: C0", "1: C1"] },
      ] },
    { say: "`f+1 = 2` answers are sufficient. They also name the prior configurations, so no oracle is necessary.",
      do: [
        { op: "msg", from: "m1", to: "p", label: "MatchB(1, {C0})" },
        { op: "msg", from: "m2", to: "p", label: "MatchB(1, {C0})" },
        { op: "mark", id: "m1", state: "quorum" },
        { op: "mark", id: "m2", state: "quorum" },
        { op: "set", id: "p", lines: ["H1 = {C0}"] },
      ] },
  ],
};
export default scene;

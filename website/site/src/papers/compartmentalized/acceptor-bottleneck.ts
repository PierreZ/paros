// Section 3.2, "Bottleneck": with majority quorums, more acceptors do not
// lower the share of each acceptor. The shares are majority / acceptors, with
// the votes spread equally.
import type { Op, Scene } from "../../papers";

const share = (n: number, text: string): Op[] =>
  Array.from({ length: n }, (_, k) => ({ op: "set", id: `a${k + 1}`, lines: ["share", text] })); // v2: meter

const scene: Scene = {
  title: "More acceptors, but still a majority",
  grid: [4, 4],
  actors: [
    { id: "p1", kind: "leader", label: "p1", at: [1, 0] },
    { id: "l1", kind: "proxy-leader", label: "l1", at: [2, 1] },
    { id: "l2", kind: "proxy-leader", label: "l2", at: [0, 1] },
    { id: "l3", kind: "proxy-leader", label: "l3", at: [3, 1], hidden: true },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 2] },
    { id: "a4", kind: "acceptor", label: "a4", at: [3, 2], hidden: true },
    { id: "a5", kind: "acceptor", label: "a5", at: [0, 3], hidden: true },
    { id: "a6", kind: "acceptor", label: "a6", at: [1, 3], hidden: true },
    { id: "a7", kind: "acceptor", label: "a7", at: [2, 3], hidden: true },
  ],
  groups: [
    { id: "M3", title: "majority", members: ["a1", "a2"], hidden: true },
    { id: "M5", title: "majority", members: ["a1", "a2", "a3"], hidden: true },
    { id: "M7", title: "majority: 4 of 7", members: ["a1", "a2", "a3", "a4"], hidden: true },
  ],
  steps: [
    { say: "The leader sends command `x` to one proxy leader. There are three acceptors.",
      do: [
        { op: "msg", from: "p1", to: "l1", label: "Phase2a⟨0, x⟩" },
      ] },
    { say: "The proxy leader needs the votes of a majority: 2 of the 3 acceptors.",
      do: [
        { op: "show", id: "M3" },
        { op: "msg", from: "l1", to: ["a1", "a2"], label: "Phase2a⟨0, x⟩" },
      ] },
    { say: "`a1` and `a2` vote, so `x` is chosen in log entry 0. The leader handled 2 messages for this command.",
      do: [
        { op: "msg", from: "a1", to: "l1", label: "Phase2b⟨0, x⟩" },
        { op: "msg", from: "a2", to: "l1", label: "Phase2b⟨0, x⟩" },
        { op: "title", id: "M3", title: "majority: 2 of 3" },
        { op: "mark", id: "M3", state: "quorum" },
        { op: "set", id: "p1", lines: ["2 msgs"] }, // v2: meter
        { op: "set", id: "a1", lines: ["0:x"] },
        { op: "set", id: "a2", lines: ["0:x"] },
      ] },
    { say: "Entry 1 gets the votes of `a2` and `a3`. Entry 2 gets the votes of `a1` and `a3`.",
      do: [
        { op: "hide", id: "M3" },
        { op: "msg", from: "a2", to: "l2", label: "Phase2b⟨1, y⟩" },
        { op: "msg", from: "a3", to: "l2", label: "Phase2b⟨1, y⟩" },
        { op: "msg", from: "a1", to: "l1", label: "Phase2b⟨2, z⟩" },
        { op: "msg", from: "a3", to: "l1", label: "Phase2b⟨2, z⟩" },
        { op: "set", id: "a1", lines: ["0:x", "2:z"] },
        { op: "set", id: "a2", lines: ["0:x", "1:y"] },
        { op: "set", id: "a3", lines: ["1:y", "2:z"] },
      ] },
    { say: "After 3 commands, each acceptor voted 2 times. Its share of the commands is 2/3.",
      do: share(3, "2/3") },
    { say: "Now there are five acceptors. A majority is 3, so the next command needs 3 votes.",
      do: [
        { op: "show", id: ["a4", "a5"] },
        { op: "mark", id: "a4", state: "new" },
        { op: "mark", id: "a5", state: "new" },
        ...["a1", "a2", "a3"].map((id): Op => ({ op: "set", id, lines: [] })),
        { op: "msg", from: "p1", to: "l1", label: "Phase2a⟨3, u⟩" },
      ] },
    { say: "The proxy leader sends `u` to three acceptors.",
      do: [
        { op: "show", id: "M5" },
        { op: "msg", from: "l1", to: ["a1", "a2", "a3"], label: "Phase2a⟨3, u⟩" },
      ] },
    { say: "All three votes must come back before `u` is chosen.",
      do: [
        { op: "msg", from: "a1", to: "l1", label: "Phase2b⟨3, u⟩" },
        { op: "msg", from: "a2", to: "l1", label: "Phase2b⟨3, u⟩" },
        { op: "msg", from: "a3", to: "l1", label: "Phase2b⟨3, u⟩" },
        { op: "title", id: "M5", title: "majority: 3 of 5" },
        { op: "mark", id: "M5", state: "quorum" },
        { op: "set", id: "a1", lines: ["3:u"] },
        { op: "set", id: "a2", lines: ["3:u"] },
        { op: "set", id: "a3", lines: ["3:u"] },
      ] },
    { say: "Reason 1 is gone: the leader still handles 2 messages. The proxy leader handles more, `1 + 3 + 3 + 2 = 9`, so we add a proxy leader.",
      do: [
        { op: "show", id: "l3" },
        { op: "mark", id: "l3", state: "new" },
        { op: "set", id: "l1", lines: ["9 msgs"] }, // v2: meter
      ] },
    { say: "Reason 2 stays. With five acceptors, the share of each acceptor is 3/5.",
      do: [{ op: "mark", id: "a4", state: "idle" }, { op: "mark", id: "a5", state: "idle" }, ...share(5, "3/5")] },
    { say: "With seven acceptors, a command needs 4 votes and the share is 4/7. We more than doubled the acceptors for almost nothing.",
      do: [
        { op: "hide", id: "M5" },
        { op: "show", id: ["a6", "a7", "M7"] },
        { op: "mark", id: "M7", state: "quorum" },
        { op: "mark", id: "a6", state: "new" },
        { op: "mark", id: "a7", state: "new" },
        ...share(7, "4/7"),
      ] },
    { say: "With majorities, the share of each acceptor never goes below 1/2.",
      do: share(7, "> 1/2") }, // v2: hot (the acceptors)
  ],
};
export default scene;

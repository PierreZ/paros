// Section 3.2, "Bottleneck": with majority quorums, more acceptors do not
// lower the share of each acceptor. The shares are majority / acceptors, with
// the votes spread equally. The bar of a leader or a proxy leader is out of 10
// messages for one command.
import type { Op, Scene } from "../../papers";

const share = (n: number, votes: number, label: string): Op[] =>
  Array.from({ length: n }, (_, k) => ({ op: "meter", id: `a${k + 1}`, value: votes / n, label }));
const ACCEPTORS = ["a1", "a2", "a3", "a4", "a5", "a6", "a7"];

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
  marks: { hot: "bottleneck" },
  steps: [
    { say: "The leader sends command `x` to one proxy leader. There are three acceptors.",
      do: [
        { op: "msg", from: "p1", to: "l1", label: "Phase2a⟨0, x⟩" },
      ] },
    { say: "The proxy leader needs the votes of a majority: 2 of the 3 acceptors.",
      do: [
        { op: "lit", set: "e0", ids: ["a1", "a2"], title: "majority for entry 0" },
        { op: "msg", from: "l1", to: ["a1", "a2"], label: "Phase2a⟨0, x⟩" },
      ] },
    { say: "`a1` and `a2` vote, so `x` is chosen in log entry 0. The leader handled 2 messages for this command.",
      do: [
        { op: "msg", from: "a1", to: "l1", label: "Phase2b⟨0, x⟩" },
        { op: "msg", from: "a2", to: "l1", label: "Phase2b⟨0, x⟩" },
        { op: "meter", id: "p1", value: 0.2, label: "2 msgs" },
        { op: "set", id: "a1", lines: ["0:x"] },
        { op: "set", id: "a2", lines: ["0:x"] },
      ] },
    { say: "The next command, `y`, is in entry 1. It gets the votes of `a2` and `a3` (the requests are not drawn).",
      do: [
        { op: "msg", from: "a2", to: "l2", label: "Phase2b⟨1, y⟩" },
        { op: "msg", from: "a3", to: "l2", label: "Phase2b⟨1, y⟩" },
        { op: "lit", set: "e1", ids: ["a2", "a3"], title: "majority for entry 1" },
        { op: "set", id: "a2", lines: ["0:x", "1:y"] },
        { op: "set", id: "a3", lines: ["1:y"] },
      ] },
    { say: "Command `z`, in entry 2, gets the votes of `a1` and `a3` (the requests are not drawn).",
      do: [
        { op: "msg", from: "a1", to: "l1", label: "Phase2b⟨2, z⟩" },
        { op: "msg", from: "a3", to: "l1", label: "Phase2b⟨2, z⟩" },
        { op: "lit", set: "e2", ids: ["a1", "a3"], title: "majority for entry 2" },
        { op: "set", id: "a1", lines: ["0:x", "2:z"] },
        { op: "set", id: "a3", lines: ["1:y", "2:z"] },
      ] },
    { say: "Each acceptor is in two of the three majorities. Its share of the commands is 2/3.",
      do: share(3, 2, "2/3") },
    { say: "Now there are five acceptors. A majority is 3, so the next command needs 3 votes.",
      do: [
        { op: "show", id: ["a4", "a5"] },
        { op: "mark", id: "a4", state: "new" },
        { op: "mark", id: "a5", state: "new" },
        ...["e0", "e1", "e2"].map((set): Op => ({ op: "lit", set, ids: null })),
        ...["a1", "a2", "a3"].map((id): Op => ({ op: "set", id, lines: [] })),
        { op: "msg", from: "p1", to: "l1", label: "Phase2a⟨3, u⟩" },
      ] },
    { say: "The proxy leader sends `u` to three acceptors.",
      do: [
        { op: "lit", set: "more", ids: ["a1", "a2", "a3"], title: "majority: 3 of 5" },
        { op: "msg", from: "l1", to: ["a1", "a2", "a3"], label: "Phase2a⟨3, u⟩" },
      ] },
    { say: "All three votes must come back before `u` is chosen.",
      do: [
        { op: "msg", from: "a1", to: "l1", label: "Phase2b⟨3, u⟩" },
        { op: "msg", from: "a2", to: "l1", label: "Phase2b⟨3, u⟩" },
        { op: "msg", from: "a3", to: "l1", label: "Phase2b⟨3, u⟩" },
        { op: "set", id: "a1", lines: ["3:u"] },
        { op: "set", id: "a2", lines: ["3:u"] },
        { op: "set", id: "a3", lines: ["3:u"] },
      ] },
    { say: "Reason 1 is gone: the leader still handles 2 messages. The proxy leader now handles 9 messages, with 2 for the replicas (not drawn), so we add a proxy leader.",
      do: [
        { op: "show", id: "l3" },
        { op: "mark", id: "l3", state: "new" },
        { op: "meter", id: "l1", value: 0.9, label: "9 msgs" },
      ] },
    { say: "Reason 2 stays. With five acceptors, the share of each acceptor is 3/5.",
      do: [
        { op: "mark", id: "a4", state: "idle" },
        { op: "mark", id: "a5", state: "idle" },
        ...["a1", "a2", "a3"].map((id): Op => ({ op: "set", id, lines: [] })),
        ...share(5, 3, "3/5"),
      ] },
    { say: "With seven acceptors, a command needs 4 votes and the share is 4/7. We more than doubled the acceptors for almost nothing.",
      do: [
        { op: "show", id: ["a6", "a7"] },
        { op: "lit", set: "more", ids: ["a1", "a2", "a3", "a4"], title: "majority: 4 of 7" },
        { op: "mark", id: "a6", state: "new" },
        { op: "mark", id: "a7", state: "new" },
        ...share(7, 4, "4/7"),
      ] },
    { say: "With majorities, the share of each acceptor is always more than 1/2. So the acceptors stay a possible bottleneck.",
      do: [
        { op: "lit", set: "more", ids: null },
        ...ACCEPTORS.map((id): Op => ({ op: "mark", id, state: "hot" })),
        ...share(7, 4, "> 1/2"),
      ] },
  ],
};
export default scene;

// Section 8, "Cheap Paxos": f+1 acceptors with matchmakers, f = 1. The paper
// names this deployment only; what happens after the failure is our reading of
// its quorums (section 6, "Fast Paxos": one unanimous Phase 2 quorum, Phase 1
// quorums of one acceptor).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "f+1 acceptors with matchmakers (our reading)",
  grid: [3, 3],
  actors: [
    { id: "m1", kind: "matchmaker", label: "m1", at: [0, 0] },
    { id: "m2", kind: "matchmaker", label: "m2", at: [1, 0] },
    { id: "m3", kind: "matchmaker", label: "m3", at: [2, 0] },
    { id: "p", kind: "leader", label: "leader", at: [1, 1] },
    { id: "d1", kind: "acceptor", label: "d1", at: [0, 2] },
    { id: "d2", kind: "acceptor", label: "d2", at: [1, 2] },
    { id: "d3", kind: "acceptor", label: "d3", at: [2, 2], hidden: true },
  ],
  steps: [
    { say: "Our example with `f = 1`: the leader of round 0 uses only `d1` and `d2`. The three matchmakers have this configuration.",
      do: ["m1", "m2", "m3"].map((id) => ({ op: "set" as const, id, lines: ["0: d1 d2"] })) },
    { say: "Phase 2 needs a vote of both. One vote is lost with `d2`, so the write waits.",
      do: [{ op: "msg", from: "p", to: "d1", label: "Phase2A(0, x)" }, { op: "msg", from: "p", to: "d2", label: "Phase2A(0, x)", lost: true }, { op: "mark", id: "d2", state: "down" }, { op: "mark", id: "d1", state: "voted" }, { op: "set", id: "d1", lines: ["x in 0"] }, { op: "set", id: "p", lines: ["x waits"] }] },
    { say: "The leader selects a new configuration with `d3`. Each matchmaker processes one message.",
      do: [{ op: "show", id: "d3" }, { op: "mark", id: "d3", state: "new" }, { op: "msg", from: "p", to: ["m1", "m2", "m3"], label: "MatchA(1, {d1, d3})" },
        ...["m1", "m2", "m3"].map((id) => ({ op: "set" as const, id, lines: ["0: d1 d2", "1: d1 d3"] }))] },
    { do: [{ op: "msg", from: "m1", to: "p", label: "MatchB(1, {(0, {d1, d2})})" }, { op: "msg", from: "m2", to: "p", label: "MatchB(1, {(0, {d1, d2})})" }, { op: "mark", id: "m1", state: "quorum" }, { op: "mark", id: "m2", state: "quorum" }] },
    { say: "One acceptor is a Phase 1 quorum of the old configuration. `d1` is alive, so Phase 1 can end.",
      do: [{ op: "msg", from: "p", to: "d1", label: "Phase1A(1)" }] },
    { do: [{ op: "msg", from: "d1", to: "p", label: "Phase1B(1, 0, x)" }, { op: "mark", id: "d1", state: "quorum" }] },
    { say: "The write continues on `d1` and `d3`.",
      do: [{ op: "msg", from: "p", to: ["d1", "d3"], label: "Phase2A(1, x)" }, { op: "mark", id: "d1", state: "voted" }, { op: "mark", id: "d3", state: "voted" }, { op: "set", id: "d1", lines: ["x in 1"] }, { op: "set", id: "d3", lines: ["x in 1"] }] },
    { do: [{ op: "msg", from: "d1", to: "p", label: "Phase2B(1)" }, { op: "msg", from: "d3", to: "p", label: "Phase2B(1)" }, { op: "mark", id: "p", state: "chosen" }, { op: "set", id: "p", lines: ["x chosen"] }] },
  ],
};
export default scene;

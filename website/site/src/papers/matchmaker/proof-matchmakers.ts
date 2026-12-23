// Appendix B: what a majority of the old matchmakers knows reaches each later
// set. Example: round 5 is registered, then the set changes. The Paxos
// decision that chooses the new set is not in the drawing.
import type { Op, Scene } from "../../papers";

const all = (ids: string[], lines: string[]): Op[] => ids.map((id) => ({ op: "set", id, lines }));
const NEW = ["n1", "n2", "n3"];

const scene: Scene = {
  title: "Round 5 on its way to the new matchmakers",
  grid: [3, 4],
  actors: [
    { id: "m1", kind: "matchmaker", label: "m1", at: [0, 0] },
    { id: "m2", kind: "matchmaker", label: "m2", at: [1, 0] },
    { id: "m3", kind: "matchmaker", label: "m3", at: [2, 0] },
    { id: "p", kind: "proposer", label: "proposers", at: [1, 1] },
    { id: "n1", kind: "matchmaker", label: "n1", at: [0, 3] },
    { id: "n2", kind: "matchmaker", label: "n2", at: [1, 3] },
    { id: "n3", kind: "matchmaker", label: "n3", at: [2, 3] },
  ],
  groups: [
    { id: "O", title: "Mold", members: ["m1", "m2", "m3"] },
    { id: "N", title: "Mnew", members: NEW },
  ],
  steps: [
    { say: "Our example: round 5 completed its matchmaking at a majority of `Mold`: `m1` and `m2`.",
      do: [...all(["m1", "m2"], ["5: C5"]), ...all(["m3"], ["empty"]), ...all(NEW, ["not started"]), { op: "lit", set: "r5", ids: ["m1", "m2"], title: "majority that knows round 5" }] },
    { say: "Then the set `Mold` stops. A proposer waits for a majority of its logs.",
      do: [{ op: "msg", from: "p", to: ["m1", "m2", "m3"], label: "StopA()" }] },
    { say: "The first answer comes from `m3`, which has no entry.",
      do: [{ op: "msg", from: "m3", to: "p", label: "StopB({}, 0)" }] },
    { say: "This majority is `m2` and `m3`. Two majorities of one set share a machine: `m2` knows round 5.",
      do: [{ op: "msg", from: "m2", to: "p", label: "StopB({(5, C5)}, 0)" }, { op: "mark", id: "m1", state: "retired" }, { op: "lit", set: "st", ids: ["m2", "m3"], title: "majority that gives its logs" }, { op: "set", id: "p", lines: ["L = {(5, C5)}"] }] },
    { say: "Each matchmaker of `Mnew` starts with the union of these logs, so all of them know round 5. Before they start, Paxos must also choose `Mnew`; that is not drawn.",
      do: [{ op: "msg", from: "p", to: NEW, label: "L = {(5, C5)}, w = 0" }, ...all(NEW, ["5: C5"]), { op: "set", id: "p", lines: [] }, { op: "lit", set: "r5", ids: null }, { op: "lit", set: "st", ids: null }, { op: "mark", id: "m2", state: "retired" }, { op: "mark", id: "m3", state: "retired" }] },
    { say: "The past: round 7 asks a majority of `Mnew`, and it hears about `C5`.",
      do: [{ op: "msg", from: "p", to: NEW, label: "MatchA(7, C7)" }, ...all(NEW, ["5: C5", "7: C7"])] },
    { do: [{ op: "msg", from: "n1", to: "p", label: "MatchB(7, 0, {(5, C5)})" }, { op: "msg", from: "n2", to: "p", label: "MatchB(7, 0, {(5, C5)})" }, { op: "lit", set: "r7", ids: ["n1", "n2"], title: "majority that answers round 7" }, { op: "set", id: "p", lines: ["H7 = {C5}"] }] },
    { say: "The future: a late proposer tries to register the lower round 3 at `Mnew`.",
      do: [{ op: "lit", set: "r7", ids: null }, { op: "set", id: "p", lines: [] }, { op: "msg", from: "p", to: NEW, label: "MatchA(3, C3)" }] },
    { say: "Each one has a round above 3, so each one ignores the message. Round 3 can never choose a value.",
      do: [{ op: "set", id: "p", lines: ["3: no answer"] }] },
  ],
};
export default scene;

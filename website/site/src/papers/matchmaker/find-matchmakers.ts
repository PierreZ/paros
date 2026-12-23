// Section 5, end: the chain of matchmaker sets, and the name service.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A proposer follows the chain",
  grid: [3, 3],
  actors: [
    { id: "m", kind: "matchmaker", label: "M0", at: [0, 0] },
    { id: "n", kind: "matchmaker", label: "M1", at: [1, 0] },
    { id: "q", kind: "matchmaker", label: "M2", at: [2, 0] },
    { id: "p1", kind: "proposer", label: "p1", at: [1, 1] },
    { id: "d", kind: "log", label: "names", at: [0, 1] },
    { id: "p2", kind: "proposer", label: "p2", at: [0, 2], hidden: true },
  ],
  steps: [
    { say: "Our example: the matchmakers changed two times. The set `M2` is active, and each older set knows its successor.",
      do: [
        { op: "set", id: "m", lines: ["next: M1"] },
        { op: "set", id: "n", lines: ["next: M2"] },
        { op: "set", id: "q", lines: ["active"] },
        { op: "set", id: "p1", lines: ["knows M0"] },
      ] },
    { say: "The proposer `p1` knows only `M0`, and it starts round 9.",
      do: [{ op: "msg", from: "p1", to: "m", label: "MatchA(9, C9)" }] },
    { say: "`M0` is stopped, so it does not store the configuration. It names its successor.",
      do: [
        { op: "msg", from: "m", to: "p1", label: "ask M1" },
        { op: "set", id: "p1", lines: ["knows M1"] },
      ] },
    { say: "`M1` is stopped too. The proposer repeats until it finds an active set.",
      do: [{ op: "msg", from: "p1", to: "n", label: "MatchA(9, C9)" }] },
    { do: [
        { op: "msg", from: "n", to: "p1", label: "ask M2" },
        { op: "set", id: "p1", lines: ["knows M2"] },
      ] },
    { say: "`M2` is active. The matchmaking works as usual.",
      do: [{ op: "msg", from: "p1", to: "q", label: "MatchA(9, C9)" }] },
    { do: [{ op: "msg", from: "q", to: "p1", label: "MatchB(9, w, H9)" }] },
    { say: "Now `M0` must shut down. First, a name service must store the successor of `M0`; the paper does not say who writes it.",
      do: [
        { op: "msg", from: "m", to: "d", label: "after M0: M1" },
        { op: "set", id: "d", lines: ["M0 → M1"] },
      ] },
    { say: "Then `M0` can shut down.",
      do: [{ op: "mark", id: "m", state: "retired" }] },
    { say: "Another proposer `p2` still knows only `M0`. The name service gives it the next link.",
      do: [{ op: "show", id: "p2" }, { op: "set", id: "p2", lines: ["knows M0"] }] },
    { do: [{ op: "msg", from: "p2", to: "d", label: "after M0?" }] },
    { say: "Then `p2` asks `M1`, and it follows the chain to `M2` as `p1` did.",
      do: [
        { op: "msg", from: "d", to: "p2", label: "M1" },
        { op: "set", id: "p2", lines: ["knows M1"] },
      ] },
  ],
};
export default scene;

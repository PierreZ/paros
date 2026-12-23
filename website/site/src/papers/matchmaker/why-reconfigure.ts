// Our example: the same two failures with no replacement, then with one
// (f = 1).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Two failures, with and without a replacement",
  grid: [4, 2],
  actors: [
    { id: "p", kind: "leader", label: "p1", at: [1, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
    { id: "b1", kind: "acceptor", label: "b1", at: [3, 1], hidden: true },
  ],
  groups: [
    { id: "C0", title: "configuration C0", members: ["a1", "a2", "a3"] },
    { id: "C1", title: "configuration C1", members: ["a2", "a3", "b1"], hidden: true },
  ],
  steps: [
    { say: "Our example, not a figure of the paper: a leader fills a log of slots. Three acceptors give `f = 1`, so one failure is permitted.",
      do: [
        { op: "slots", id: "p", cells: [{ label: "", state: "empty" }, { label: "", state: "empty" }, { label: "", state: "empty" }] },
      ] },
    { say: "Slot 1 gets the value `x`.",
      do: [
        { op: "msg", from: "p", to: ["a1", "a2", "a3"], label: "Phase2A, slot 1: x" },
        { op: "set", id: "a1", lines: ["x"] },
        { op: "set", id: "a2", lines: ["x"] },
        { op: "set", id: "a3", lines: ["x"] },
      ] },
    { do: [
        { op: "msg", from: "a1", to: "p", label: "Phase2B, slot 1" },
        { op: "msg", from: "a2", to: "p", label: "Phase2B, slot 1" },
        { op: "msg", from: "a3", to: "p", label: "Phase2B, slot 1" },
        { op: "slots", id: "p", cells: [{ label: "x", state: "chosen" }, { label: "", state: "empty" }, { label: "", state: "empty" }] },
      ] },
    { say: "The acceptor `a1` fails. Two of three acceptors are still a quorum.",
      do: [
        { op: "mark", id: "a1", state: "down" },
      ] },
    { do: [
        { op: "msg", from: "p", to: ["a2", "a3"], label: "Phase2A, slot 2: y" },
        { op: "set", id: "a2", lines: ["x, y"] },
        { op: "set", id: "a3", lines: ["x, y"] },
      ] },
    { do: [
        { op: "msg", from: "a2", to: "p", label: "Phase2B, slot 2" },
        { op: "msg", from: "a3", to: "p", label: "Phase2B, slot 2" },
        { op: "slots", id: "p", cells: [{ label: "x", state: "chosen" }, { label: "y", state: "chosen" }, { label: "", state: "empty" }] },
      ] },
    { say: "Nobody replaces `a1`. Then `a2` fails too.",
      do: [
        { op: "mark", id: "a2", state: "down" },
      ] },
    { say: "One acceptor is not a quorum. Slot 3 gets no second vote, and the log stops.",
      do: [
        { op: "msg", from: "p", to: "a3", label: "Phase2A, slot 3: z" },
        { op: "set", id: "a3", lines: ["x, y, z"] },
        { op: "slots", id: "p", cells: [{ label: "x", state: "chosen" }, { label: "y", state: "chosen" }, { label: "z", state: "pending" }] },
      ] },
    { do: [
        { op: "msg", from: "a3", to: "p", label: "Phase2B, slot 3" },
        { op: "set", id: "p", lines: ["1 vote", "of 2"] },
      ] },
    { say: "Now go back to the time when only `a1` was down.",
      do: [
        { op: "mark", id: "a2", state: "idle" },
        { op: "set", id: "a3", lines: ["x, y"] },
        { op: "set", id: "p", lines: [] },
        { op: "slots", id: "p", cells: [{ label: "x", state: "chosen" }, { label: "y", state: "chosen" }, { label: "", state: "empty" }] },
      ] },
    { say: "A new machine `b1` takes the place of `a1`. This is a reconfiguration; the drawing does not show its messages.",
      do: [
        { op: "hide", id: "C0" },
        { op: "show", id: ["C1", "b1"] },
        { op: "mark", id: "b1", state: "new" },
      ] },
    { say: "After the reconfiguration is complete, `a2` can fail, and the log continues.",
      do: [
        { op: "mark", id: "a2", state: "down" },
      ] },
    { do: [
        { op: "msg", from: "p", to: ["a3", "b1"], label: "Phase2A, slot 3: z" },
        { op: "set", id: "a3", lines: ["x, y, z"] },
        { op: "set", id: "b1", lines: ["z"] },
      ] },
    { do: [
        { op: "msg", from: "a3", to: "p", label: "Phase2B, slot 3" },
        { op: "msg", from: "b1", to: "p", label: "Phase2B, slot 3" },
        { op: "slots", id: "p", cells: [{ label: "x", state: "chosen" }, { label: "y", state: "chosen" }, { label: "z", state: "chosen" }] },
        { op: "set", id: "p", lines: ["2 votes", "of 2"] },
      ] },
  ],
};
export default scene;

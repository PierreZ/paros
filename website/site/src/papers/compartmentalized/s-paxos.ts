// Figure 25 of the paper (f = 1). Each server has five roles, so its name is s:
// the tag of a box is only the role that the scene follows. The dashed messages
// are the thin ones of the figure.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "S-Paxos: first the command, then its id",
  grid: [3, 3],
  actors: [
    { id: "s1", kind: "leader", label: "s1", at: [1, 0] },
    { id: "s2", kind: "stabilizer", label: "s2", at: [0, 1] },
    { id: "s3", kind: "disseminator", label: "s3", at: [2, 1] },
    { id: "c1", kind: "client", label: "c1", at: [1, 2] },
  ],
  groups: [{ id: "servers", title: "2f + 1 servers", members: ["s1", "s2", "s3"] }],
  paths: ["with the command", "no command: an id or a result"],
  steps: [
    { say: "Each server has all five roles. A tag shows only the role that we follow here: `s1` is the leader, `s2` a stabilizer and `s3` the disseminator." },
    { say: "The client sends `x` to any server, here `s3`. A solid line carries the command, and a dashed line does not.",
      do: [
        { op: "msg", from: "c1", to: "s3", label: "x" },
        { op: "set", id: "s3", lines: ["x"] },
      ] },
    { say: "Server `s3` gives `x` a unique id, and broadcasts both.",
      do: [
        { op: "msg", from: "s3", to: ["s1", "s2"], label: "x, id" },
        { op: "set", id: "s3", lines: ["id → x"] },
      ] },
    { say: "Each server is a stabilizer: it keeps the pair in memory.",
      do: [
        { op: "set", id: "s1", lines: ["id → x"] },
        { op: "set", id: "s2", lines: ["id → x"] },
      ] },
    { say: "Servers `s1` and `s2` broadcast an acknowledgement to all servers. It has the id only.",
      do: [
        { op: "msg", from: "s1", to: ["s2", "s3"], label: "ack(id)", dashed: true },
        { op: "msg", from: "s2", to: ["s1", "s3"], label: "ack(id)", dashed: true },
      ] },
    { say: "The leader has acknowledgements from a majority: `x` is stable.",
      do: [{ op: "set", id: "s1", lines: ["id → x", "id stable"] }] },
    { say: "The leader runs MultiPaxos on the id.",
      do: [
        { op: "msg", from: "s1", to: ["s2", "s3"], label: "Phase2a⟨i, id⟩", dashed: true },
        { op: "set", id: "s1", lines: ["id → x", "id stable", "log i: id"] },
      ] },
    { say: "The servers vote for the id, so the id is chosen.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "Phase2b⟨i, id⟩", dashed: true },
        { op: "msg", from: "s3", to: "s1", label: "Phase2b⟨i, id⟩", dashed: true },
        { op: "mark", id: "s2", state: "voted" },
        { op: "mark", id: "s3", state: "voted" },
        { op: "mark", id: "s1", state: "chosen" },
      ] },
    { say: "The leader tells the other servers that the id is chosen.",
      do: [
        { op: "msg", from: "s1", to: ["s2", "s3"], label: "chosen⟨i, id⟩", dashed: true },
        { op: "set", id: "s2", lines: ["id → x", "log i: id"] },
        { op: "set", id: "s3", lines: ["id → x", "log i: id"] },
      ] },
    { say: "Server `s3` finds `x` in its memory and executes it.",
      do: [{ op: "set", id: "s3", lines: ["id → x", "log i: id", "executed x"] }] },
    { say: "Then it answers the client.",
      do: [{ op: "msg", from: "s3", to: "c1", label: "result of x", dashed: true }] },
  ],
};
export default scene;

// Section 2.3, "Reconfigure", with the logs of Figure 1 (i). The leader S2 and
// the new node S6 are our example.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const full = [ok("1"), ok("2"), ok("3")];
const conf = { label: "cfg" };

const scene: Scene = {
  title: "The new configuration needs the old majority",
  grid: [4, 2],
  actors: [
    { id: "s2", kind: "server", label: "S2", at: [1, 0] },
    { id: "s6", kind: "server", label: "S6", at: [3, 0], hidden: true },
    { id: "s1", kind: "server", label: "S1", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [1, 1] },
    { id: "s4", kind: "server", label: "S4", at: [2, 1] },
    { id: "s5", kind: "server", label: "S5", at: [3, 1] },
  ],
  steps: [
    { say: "Figure 1 (i): entry 1 is faulty on `S1`, and `S4` and `S5` are down. In our example, `S2` is the leader.",
      do: [
        { op: "set", id: "s2", lines: ["leader"] },
        { op: "slots", id: "s1", cells: [{ label: "1", state: "faulty" }, ok("2"), ok("3")] },
        { op: "slots", id: "s2", cells: full },
        { op: "slots", id: "s3", cells: full },
        { op: "slots", id: "s4", cells: full },
        { op: "slots", id: "s5", cells: full },
        { op: "mark", id: "s4", state: "down" },
        { op: "mark", id: "s5", state: "down" },
      ] },
    { say: "The plan is to remove the faulty node `S1` and to add a new node `S6`.",
      do: [
        { op: "show", id: "s6" },
        { op: "mark", id: "s6", state: "new" },
        { op: "set", id: "s1", lines: ["to remove"] },
      ] },
    { say: "The change is an entry of the log. The leader sends the configuration entry `cfg` to the old nodes.",
      do: [
        { op: "msg", from: "s2", to: "s3", label: "cfg" },
        { op: "msg", from: "s2", to: ["s4", "s5"], label: "cfg", lost: true },
        { op: "slots", id: "s2", cells: [...full, conf] },
        { op: "slots", id: "s3", cells: [...full, conf] },
      ] },
    { say: "Only two of the five nodes persist it: `S4` and `S5` are down, and `S1` cannot take part. The entry is not committed, so `S6` cannot join and the system stays unavailable.",
      do: [
        { op: "msg", from: "s3", to: "s2", label: "persisted" },
        { op: "set", id: "s2", lines: ["leader", "2 of 5"] },
        { op: "set", id: "s6", lines: ["not a member"] },
      ] },
  ],
};
export default scene;

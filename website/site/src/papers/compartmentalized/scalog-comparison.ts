// Section 8.7: the deployment of Scalog, with the replicas that the authors
// added, and then with proxy replicas. The other machines of the 17 are not
// drawn: the paper does not name them.
import type { Scene } from "../../papers";

const servers = ["s1", "s2", "s3", "s4", "s5", "s6"];

const scene: Scene = {
  title: "Scalog with replicas",
  grid: [6, 4],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "c2", kind: "client", label: "c2", at: [2, 0] },
    { id: "agg", kind: "log", label: "aggr.", at: [5, 0] },
    ...servers.map((id, k) => ({ id, kind: "log" as const, label: id, at: [k, 1] as [number, number] })),
    ...["r1", "r2", "r3", "r4", "r5"].map((id, k) => ({ id, kind: "log" as const, label: id, at: [k, 2] as [number, number], hidden: true })),
    ...["pr1", "pr2", "pr3", "pr4"].map((id, k) => ({ id, kind: "log" as const, label: id, at: [k, 3] as [number, number], hidden: true })),
  ],
  groups: [
    { id: "S1", title: "shard 1", members: ["s1", "s2"] },
    { id: "S2", title: "shard 2", members: ["s3", "s4"] },
    { id: "S3", title: "shard 3", members: ["s5", "s6"] },
    { id: "RE", title: "5 replicas", members: ["r1", "r2", "r3", "r4", "r5"], hidden: true },
    { id: "R2", title: "2 replicas", members: ["r1", "r2"], hidden: true },
    { id: "PX", title: "4 proxy replicas", members: ["pr1", "pr2", "pr3", "pr4"], hidden: true },
  ],
  marks: { hot: "bottleneck" },
  steps: [
    { say: "In the paper, Scalog has 3 shards of 2 servers, and one aggregator, `aggr.` (section 8.7). Clients send commands to the servers.",
      do: [
        { op: "msg", from: "c1", to: "s1", label: "commands" },
        { op: "msg", from: "c2", to: "s3", label: "commands" },
      ] },
    { say: "The servers make batches, very efficiently.",
      do: servers.map((id) => ({ op: "set" as const, id, lines: ["batch"] })) },
    { say: "After every 100 commands, a server sends its local cut to the aggregator (section 8.7). Here, `s6` does it; the others do the same.",
      do: [{ op: "msg", from: "s6", to: "agg", label: "local cut" }] },
    { say: "The authors use one aggregator, for simplicity. They checked that it is never the bottleneck." },
    { say: "Scalog is a log and has no replicas. To compare it, the authors add 5 replicas (section 8.7).",
      do: [{ op: "show", id: ["RE", "r1", "r2", "r3", "r4", "r5"] }, { op: "mark", id: "RE", state: "new" }] },
    { say: "The batches are not the bottleneck: the replicas are. The paper measures about 400,000 commands per second on 17 machines (section 8.7).",
      do: [
        { op: "mark", id: "RE", state: "idle" },
        ...["r1", "r2", "r3", "r4", "r5"].map((id) => ({ op: "mark" as const, id, state: "hot" as const })),
      ] },
    { say: "So the authors split the replicas: 2 replicas and 4 proxy replicas (section 8.7). The paper does not say what a proxy replica does.",
      do: [
        { op: "hide", id: ["RE", "r3", "r4", "r5"] },
        { op: "mark", id: "r1", state: "idle" },
        { op: "mark", id: "r2", state: "idle" },
        { op: "show", id: ["R2", "PX", "pr1", "pr2", "pr3", "pr4"] },
        { op: "mark", id: "PX", state: "new" },
      ] },
    { say: "This is one machine more. The paper measures about 650,000 commands per second, 1.625 times as much (section 8.7).",
      do: [{ op: "mark", id: "PX", state: "idle" }] },
  ],
};
export default scene;

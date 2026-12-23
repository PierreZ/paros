// Figure 7 (a) and (c) of the paper: the numbers printed on top of the bars, the
// throughput of CTRL normalized to that of the original system, on an HDD.
import type { Scene } from "../../papers";

const scene: Scene = {
  kind: "chart",
  title: "Figure 7 (a) and (c): writes on an HDD",
  unit: "of the original",
  max: 1.1,
  bars: [
    { id: "l2", label: "LogCabin, 2 clients", value: 0.82 },
    { id: "l4", label: "LogCabin, 4 clients", value: 0.83 },
    { id: "l8", label: "LogCabin, 8 clients", value: 0.85 },
    { id: "l16", label: "LogCabin, 16 clients", value: 0.9 },
    { id: "l32", label: "LogCabin, 32 clients", value: 0.9 },
    { id: "z2", label: "ZooKeeper, 2 clients", value: 0.84 },
    { id: "z4", label: "ZooKeeper, 4 clients", value: 0.88 },
    { id: "z8", label: "ZooKeeper, 8 clients", value: 0.89 },
    { id: "z16", label: "ZooKeeper, 16 clients", value: 0.89 },
    { id: "z32", label: "ZooKeeper, 32 clients", value: 0.92 },
  ],
  steps: [
    { say: "Figure 7 (a), LogCabin on an HDD, with 2 and 4 clients. Each bar is the throughput of CTRL divided by the throughput of the original system.",
      do: [{ op: "show", id: ["l2", "l4"] }] },
    { say: "With more clients, the system batches more requests. The seek to the identifiers is then shared, and the ratio goes to 0.9.",
      do: [{ op: "show", id: ["l8", "l16", "l32"] }] },
    { say: "Figure 7 (c), ZooKeeper on an HDD: 0.84 with 2 clients.",
      do: [{ op: "show", id: ["z2", "z4"] }] },
    { say: "With 32 clients the ratio is 0.92. So the overhead for 32 clients is 10% in LogCabin and 8% in ZooKeeper.",
      do: [{ op: "show", id: ["z8", "z16", "z32"] }] },
  ],
};
export default scene;

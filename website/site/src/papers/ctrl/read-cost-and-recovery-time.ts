// Figure 8 (a) and (b) of the paper: the numbers printed on top of the bars, the
// throughput of CTRL normalized to that of the original system, on an SSD.
import type { Scene } from "../../papers";

const scene: Scene = {
  kind: "chart",
  title: "Figure 8: reads on an SSD",
  unit: "of the original",
  max: 1.1,
  bars: [
    { id: "l2", label: "LogCabin, 2 clients", value: 1.07 },
    { id: "l4", label: "LogCabin, 4 clients", value: 1.02 },
    { id: "l8", label: "LogCabin, 8 clients", value: 1 },
    { id: "l16", label: "LogCabin, 16 clients", value: 0.99 },
    { id: "l32", label: "LogCabin, 32 clients", value: 0.99 },
    { id: "z2", label: "ZooKeeper, 2 clients", value: 0.98 },
    { id: "z4", label: "ZooKeeper, 4 clients", value: 0.98 },
    { id: "z8", label: "ZooKeeper, 8 clients", value: 1.01 },
    { id: "z16", label: "ZooKeeper, 16 clients", value: 1 },
    { id: "z32", label: "ZooKeeper, 32 clients", value: 1 },
  ],
  steps: [
    { say: "Figure 8 (a), LogCabin. Each bar is the read throughput of CTRL divided by the read throughput of the original system, on an SSD.",
      do: [{ op: "show", id: ["l2", "l4"] }] },
    { say: "From 8 clients on, the ratio is 1.0 or 0.99.",
      do: [{ op: "show", id: ["l8", "l16", "l32"] }] },
    { say: "Figure 8 (b), ZooKeeper: 0.98 with 2 and with 4 clients.",
      do: [{ op: "show", id: ["z2", "z4"] }] },
    { say: "With more clients, the ratio is 1.01 and 1.0. The paper concludes that CTRL adds no overhead to reads.",
      do: [{ op: "show", id: ["z8", "z16", "z32"] }] },
  ],
};
export default scene;

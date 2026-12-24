// Figure 7 (b) and (d) of the paper: the numbers printed on top of the bars, the
// throughput of CTRL normalized to that of the original system, on an SSD.
import type { Scene } from "../../papers";

const scene: Scene = {
  kind: "chart",
  title: "Figure 7 (b) and (d): writes on an SSD",
  unit: "of the original",
  max: 1.1,
  bars: [
    { id: "l2", label: "LogCabin, 2 clients", value: 0.98 },
    { id: "l4", label: "LogCabin, 4 clients", value: 0.99 },
    { id: "l8", label: "LogCabin, 8 clients", value: 0.99 },
    { id: "l16", label: "LogCabin, 16 clients", value: 0.97 },
    { id: "l32", label: "LogCabin, 32 clients", value: 0.96 },
    { id: "z2", label: "ZooKeeper, 2 clients", value: 1.04 },
    { id: "z4", label: "ZooKeeper, 4 clients", value: 0.98 },
    { id: "z8", label: "ZooKeeper, 8 clients", value: 0.97 },
    { id: "z16", label: "ZooKeeper, 16 clients", value: 0.97 },
    { id: "z32", label: "ZooKeeper, 32 clients", value: 0.96 },
  ],
  steps: [
    { say: "Figure 7 (b), LogCabin on an SSD: the identifiers cost much less here. The ratio is 0.98 with 2 clients and 0.99 with 4.",
      do: [{ op: "show", id: ["l2", "l4"] }] },
    { say: "The largest overhead is 4%, with 32 clients.",
      do: [{ op: "show", id: ["l8", "l16", "l32"] }] },
    { say: "Figure 7 (d), ZooKeeper on an SSD. With 2 clients, the CTRL version is 4% faster in this measurement.",
      do: [{ op: "show", id: ["z2", "z4"] }] },
    { say: "The largest overhead is again 4%, with 32 clients.",
      do: [{ op: "show", id: ["z8", "z16", "z32"] }] },
  ],
};
export default scene;

// Table 1 of the paper: the medians of the throughput of Figure 9.
import type { Scene } from "../../papers";

const scene: Scene = {
  kind: "chart",
  title: "Table 1: median throughput",
  unit: "commands/s",
  max: 20000,
  bars: [
    { id: "a0", label: "1 client, seconds 0-10", value: 2995 },
    { id: "a1", label: "1 client, seconds 10-20", value: 3177 },
    { id: "b0", label: "4 clients, seconds 0-10", value: 11874 },
    { id: "b1", label: "4 clients, seconds 10-20", value: 11478 },
    { id: "c0", label: "8 clients, seconds 0-10", value: 19146 },
    { id: "c1", label: "8 clients, seconds 10-20", value: 18446 },
  ],
  steps: [
    { say: "Table 1 of the paper, one client: the first bar is the time with no change. The second bar is the time with one change each second.",
      do: [{ op: "show", id: ["a0", "a1"] }] },
    { say: "With 4 clients, the median is about 3% lower during the changes.", do: [{ op: "show", id: ["b0", "b1"] }] },
    { say: "With 8 clients, it is about 4% lower. The paper calls these differences statistically insignificant.", do: [{ op: "show", id: ["c0", "c1"] }] },
  ],
};
export default scene;

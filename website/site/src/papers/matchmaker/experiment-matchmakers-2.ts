// Table 2 of the paper: the medians of the throughput of Figure 15.
import type { Scene } from "../../papers";

const scene: Scene = {
  kind: "chart",
  title: "Table 2: median throughput",
  unit: "commands/s",
  max: 20000,
  bars: [
    { id: "a0", label: "1 client, seconds 0-10", value: 3019 },
    { id: "a1", label: "1 client, seconds 10-20", value: 3147 },
    { id: "b0", label: "4 clients, seconds 0-10", value: 11631 },
    { id: "b1", label: "4 clients, seconds 10-20", value: 11726 },
    { id: "c0", label: "8 clients, seconds 0-10", value: 18569 },
    { id: "c1", label: "8 clients, seconds 10-20", value: 19248 },
  ],
  steps: [
    { say: "Table 2 of the paper. By the text, the first bar is the time with no change, and the second bar is the time with a new set of matchmakers each second.",
      do: [{ op: "show", id: ["a0", "a1"] }] },
    { say: "With 4 clients, the two medians are almost the same.", do: [{ op: "show", id: ["b0", "b1"] }] },
    { say: "With 8 clients too, the median during the changes is not lower.", do: [{ op: "show", id: ["c0", "c1"] }] },
  ],
};
export default scene;

// Section 2.3, "BFT": 3f+1 nodes tolerate f faults. The count of the nodes with
// a fault in each scenario of Figure 1 is ours.
import type { Scene } from "../../papers";

const scene: Scene = {
  kind: "chart",
  title: "Nodes with a fault, for a Byzantine protocol with 5 nodes",
  unit: "nodes",
  max: 5,
  bars: [
    { id: "f", label: "Tolerated by 5 nodes", value: 1, note: "3f+1 = 4 for f = 1" },
    { id: "i", label: "(i)", value: 3, note: "1 faulty log, 2 crashed" },
    { id: "ii", label: "(ii)", value: 1, note: "1 faulty log, 2 lagging" },
    { id: "iii", label: "(iii)", value: 3, note: "2 faulty logs, 1 crashed" },
    { id: "iv", label: "(iv)", value: 2, note: "2 faulty logs, 1 lagging" },
    { id: "v", label: "(v)", value: 3, note: "3 faulty logs" },
    { id: "vi", label: "(vi)", value: 5, note: "5 faulty logs" },
  ],
  steps: [
    { say: "Our count from Figure 1. A Byzantine protocol needs `3f+1` nodes, so the five nodes of the figure tolerate one fault.",
      do: [{ op: "show", id: "f" }] },
    { say: "Scenario (i) has three nodes with a fault: one faulty log and two crashed nodes. It is above the limit, so the system is unavailable.",
      do: [{ op: "show", id: "i" }] },
    { say: "Scenario (ii) has one. A lagging node is only late, and this is the one scenario where Table 1 says that BFT is correct.",
      do: [{ op: "show", id: "ii" }] },
    { say: "The other four scenarios are above the limit. BFT is unavailable in each of them.",
      do: [{ op: "show", id: ["iii", "iv", "v", "vi"] }] },
  ],
};
export default scene;

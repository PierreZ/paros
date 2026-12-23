// Section 8.4, Figure 31a: the ablation study without batches. A value of the
// text where the text gives one; the note says what the plot shows. The others
// are read from the plot (`about`). The paper also has 9 proxy leaders: a chart
// has at most ten bars, so its value is in a note.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "One step at a time",
  kind: "chart",
  unit: "commands/s",
  max: 160000,
  bars: [
    { id: "b0", label: "MultiPaxos", value: 25000 },
    { id: "b1", label: "Split, 2 proxy leaders", value: 70000 },
    { id: "b2", label: "3 proxy leaders", value: 95000, note: "read from Figure 31a", about: true },
    { id: "b3", label: "4 proxy leaders", value: 119000, note: "read from Figure 31a", about: true },
    { id: "b4", label: "5 proxy leaders", value: 128000, note: "read from Figure 31a", about: true },
    { id: "b5", label: "6 proxy leaders", value: 134000, note: "read from Figure 31a", about: true },
    { id: "b6", label: "7 proxy leaders", value: 135000 },
    { id: "b7", label: "A third replica", value: 135000, note: "the plot shows about 141,000" },
    { id: "b8", label: "8 proxy leaders", value: 144000, note: "read from Figure 31a; 9 give about 150,000", about: true },
    { id: "b9", label: "10 proxy leaders", value: 150000, note: "the plot shows about 160,000" },
  ],
  steps: [
    { say: "The paper starts with MultiPaxos: writes only, `f = 1`, no batches. It measures about 25,000 commands per second (section 8.4).",
      do: [{ op: "show", id: "b0" }] },
    { say: "It splits the roles: 2 proposers, 2 proxy leaders, 3 acceptors and 2 replicas. It measures about 70,000 (section 8.4).",
      do: [{ op: "show", id: "b1" }] },
    { say: "The proxy leaders are the bottleneck, so the paper adds a third one, then a fourth one. The peak grows (section 8.4, read from Figure 31a).",
      do: [{ op: "show", id: ["b2", "b3"] }] },
    { say: "With 5 and 6 proxy leaders, each new one gives less than the one before (section 8.4, read from Figure 31a).",
      do: [{ op: "show", id: ["b4", "b5"] }] },
    { say: "With 7 proxy leaders, the growth stops at about 135,000 in the paper (section 8.4). Now the replicas are the bottleneck.",
      do: [{ op: "show", id: "b6" }] },
    { say: "The paper adds a third replica. Its text says that the throughput does not increase; its plot shows a small increase (section 8.4, Figure 31a).",
      do: [{ op: "show", id: "b7" }] },
    { say: "The proxy leaders are the bottleneck again, so the paper adds more of them. In its plot, 8 give about 144,000 and 9 give about 150,000 (section 8.4, Figure 31a).",
      do: [{ op: "show", id: "b8" }] },
    { say: "With 10 proxy leaders, the text gives about 150,000 and the plot shows a little more (section 8.4). The leader is now the bottleneck.",
      do: [{ op: "show", id: "b9" }] },
    { say: "This last deployment has 3 replicas. The one of section 8.1 has 4, and also about 150,000 commands per second: the paper does not explain the difference (sections 8.1 and 8.4)." },
  ],
};
export default scene;

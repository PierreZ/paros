// Section 8.1: the scale of the text, and the larger values of Figure 29 (read
// from the plot: `about`).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The scale, and larger values",
  kind: "chart",
  unit: "commands/s",
  max: 250000,
  bars: [
    { id: "mp", label: "MultiPaxos", value: 25000, note: "16 bytes, 3 machines" },
    { id: "cm", label: "Compartmentalized", value: 150000, note: "16 bytes, 20 machines" },
    { id: "lin", label: "A perfect linear scale", value: 166500, note: "6.66 × 25,000, our arithmetic" },
    { id: "cm100", label: "Compartmentalized", value: 135000, note: "100 bytes, read from Figure 29", about: true },
    { id: "cm1000", label: "Compartmentalized", value: 60000, note: "1,000 bytes, read from Figure 29", about: true },
    { id: "un", label: "Unreplicated", value: 250000, note: "16 bytes" },
    { id: "un100", label: "Unreplicated", value: 210000, note: "100 bytes, read from Figure 29", about: true },
    { id: "un1000", label: "Unreplicated", value: 80000, note: "1,000 bytes, read from Figure 29", about: true },
  ],
  steps: [
    { say: "Writes only, no batches, values of 16 bytes: the paper measures about 25,000 commands per second for MultiPaxos on 3 machines (section 8.1).",
      do: [{ op: "show", id: "mp" }] },
    { say: "On 20 machines, the paper measures about 150,000 for Compartmentalized MultiPaxos (section 8.1).",
      do: [{ op: "show", id: "cm" }] },
    { say: "With 6.66 times the machines, a perfect scale gives 6.66 times the throughput. The paper gets 6 times: 90% of it (section 8.1).",
      do: [{ op: "show", id: "lin" }] },
    { say: "The paper repeats the test with larger values: 100 bytes, then 1,000 bytes. The peak goes down (section 8.1, read from Figure 29).",
      do: [{ op: "show", id: ["cm100", "cm1000"] }] },
    { say: "The peak of the unreplicated system also goes down in the paper (section 8.1, read from Figure 29).",
      do: [{ op: "show", id: ["un", "un100", "un1000"] }] },
  ],
};
export default scene;

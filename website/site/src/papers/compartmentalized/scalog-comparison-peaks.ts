// Section 8.7: the peak throughputs of the text, writes only, with batches.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The peaks of section 8.7",
  kind: "chart",
  unit: "commands/s",
  max: 800000,
  bars: [
    { id: "s", label: "Scalog", value: 400000, note: "17 machines, 5 replicas" },
    { id: "sp", label: "Scalog, split replicas", value: 650000, note: "18 machines (our arithmetic)" },
    { id: "cm", label: "Compartmentalized", value: 800000, note: "15 machines" },
  ],
  steps: [
    { say: "Writes only, with batches. The paper measures about 400,000 commands per second for Scalog on 17 machines (section 8.7).",
      do: [{ op: "show", id: "s" }] },
    { say: "With 2 replicas and 4 proxy replicas, it measures about 650,000 on one machine more (section 8.7).",
      do: [{ op: "show", id: "sp" }] },
    { say: "Compartmentalized MultiPaxos takes each step of the method. The paper measures 800,000 on 15 machines (section 8.7).",
      do: [{ op: "show", id: "cm" }] },
  ],
};
export default scene;

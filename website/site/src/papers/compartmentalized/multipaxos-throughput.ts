// Section 8.1: the peak throughputs of the text, for f = 1 and writes only.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The peaks that the paper measures",
  kind: "chart",
  unit: "commands/s",
  max: 1000000,
  bars: [
    { id: "mp", label: "MultiPaxos", value: 25000, note: "no batches, 3 machines" },
    { id: "cm", label: "Compartmentalized", value: 150000, note: "no batches, 20 machines" },
    { id: "un", label: "Unreplicated", value: 250000, note: "no batches, 1 server" },
    { id: "mpb", label: "MultiPaxos", value: 200000, note: "with batches" },
    { id: "cmb", label: "Compartmentalized", value: 800000, note: "with batches, 15 machines" },
    { id: "unb", label: "Unreplicated", value: 1000000, note: "with batches" },
  ],
  steps: [
    { say: "The paper measures about 25,000 commands per second for MultiPaxos on three machines, with writes only and no batches (section 8.1).",
      do: [{ op: "show", id: "mp" }] },
    { say: "It splits the roles: 2 proposers, 10 proxy leaders, 4 acceptors and 4 replicas. It measures about 150,000, which is 6 times as much (section 8.1).",
      do: [{ op: "show", id: "cm" }] },
    { say: "One server with no copy is the upper limit. The paper measures about 250,000 (section 8.1).",
      do: [{ op: "show", id: "un" }] },
    { say: "With batches, the paper measures about 200,000 for MultiPaxos (section 8.1).",
      do: [{ op: "show", id: "mpb" }] },
    { say: "With batches, it measures about 800,000 for Compartmentalized MultiPaxos. This deployment has 15 machines (sections 8.1 and 8.7).",
      do: [{ op: "show", id: "cmb" }] },
    { say: "The unreplicated system, now with batchers and unbatchers, gives about 1,000,000 in the paper (section 8.1).",
      do: [{ op: "show", id: "unb" }] },
  ],
};
export default scene;

// Section 8.4, Figure 31b: the ablation study with batches. A value of the text
// where the text gives one; the note says what the plot shows.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "One step at a time, with batches",
  kind: "chart",
  unit: "commands/s",
  max: 800000,
  bars: [
    { id: "b0", label: "MultiPaxos", value: 200000 },
    { id: "b1", label: "Split, batches of 10", value: 300000, note: "2 batchers, 2 unbatchers" },
    { id: "b2", label: "Batches of 50", value: 357000, note: "read from Figure 31b", about: true },
    { id: "b3", label: "Batches of 100", value: 500000, note: "the plot shows about 445,000" },
    { id: "b4", label: "3 unbatchers", value: 800000, note: "the plot shows about 705,000" },
  ],
  steps: [
    { say: "The paper starts with MultiPaxos and batches: writes only, `f = 1`. It gives 200,000 commands per second (section 8.4).",
      do: [{ op: "show", id: "b0" }] },
    { say: "It splits the roles and adds 2 batchers and 2 unbatchers. With batches of 10 commands, it measures 300,000 (section 8.4).",
      do: [{ op: "show", id: "b1" }] },
    { say: "With batches of 50, the peak grows again: about 357,000, read from Figure 31b (section 8.4).",
      do: [{ op: "show", id: "b2" }] },
    { say: "With batches of 100, the text of the paper gives 500,000. Its plot shows less, about 445,000 (section 8.4, Figure 31b).",
      do: [{ op: "show", id: "b3" }] },
    { say: "One more unbatcher gives the largest jump: about 800,000 in the text of the paper, about 705,000 in its plot (section 8.4, Figure 31b).",
      do: [{ op: "show", id: "b4" }] },
    { say: "The plot also has 4 and 5 unbatchers: about 729,000 for each, so they add little (read from Figure 31b). The text does not speak of them." },
  ],
};
export default scene;

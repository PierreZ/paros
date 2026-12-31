// The pages of each section of the top bar, in reading order. The section
// map of each index (src/components/SectionMap.astro) and the pager of each
// reading page (src/layouts/Doc.astro) read this list, so a new page is
// added here once.
export interface Page { title: string; path: string; desc: string }

export const SECTIONS: Record<string, Page[]> = {
  "paxos/": [
    { title: "Single-decree Paxos", path: "paxos/single-decree/", desc: "Two phases choose one value, once." },
    { title: "Multi-Paxos", path: "paxos/multi-paxos/", desc: "A log of slots with a stable leader." },
    { title: "Matchmaker Paxos", path: "paxos/matchmaker/", desc: "Change the acceptors with no stop." },
    { title: "Compartmentalized Paxos", path: "paxos/compartmentalized/", desc: "Split the leader into roles that scale alone." },
    { title: "Quorums", path: "paxos/quorums/", desc: "Majority and grid: who must answer." },
    { title: "Concepts", path: "paxos/concepts/", desc: "One card for each idea that paros uses, mapped onto the code." },
    { title: "The papers", path: "paxos/papers/", desc: "The papers behind the flavors, one topic for each page." },
  ],
  "service/": [
    { title: "What is the paros service?", path: "service/", desc: "One cell of machines that serves journals and heals itself." },
    { title: "What does a journal promise?", path: "service/journal/", desc: "The calls of a journal, and the answers to a write." },
    { title: "How does a cell run itself?", path: "service/cell/", desc: "One control journal, one controller, and machines that read it." },
    { title: "What happens when a machine dies?", path: "service/failures/", desc: "The failure contract, role by role." },
    { title: "How long does a cell wait?", path: "service/timers/", desc: "Every timer, with its default and its kind." },
    { title: "How do you run a cell?", path: "service/run/", desc: "Five machines on one host, then break them." },
  ],
  "code/": [
    { title: "How is the code built?", path: "code/", desc: "The crates of paros, from the pure core to the programs." },
    { title: "What is in the consensus core?", path: "code/consensus/", desc: "Each flavor, where it lives in paros-consensus, and its example." },
    { title: "How does a driver run the core?", path: "code/driver/", desc: "Input in, one Ready out: persist, then send, then learn." },
    { title: "Which roles run in one process?", path: "code/deployments/", desc: "The three deployments and the matchmaker: what each runs." },
    { title: "How is a journal built on the core?", path: "code/journal/", desc: "A few tasks, a handle of four calls, and a controller that heals." },
    { title: "What can you run?", path: "code/examples/", desc: "The examples of each crate, which CI runs." },
  ],
  "checks/": [
    { title: "How does paros show that it is right?", path: "checks/", desc: "The checks, in figures read from the code." },
    { title: "What runs in simulation?", path: "checks/simulation/", desc: "Five simulations of the code that ships, from the core to a cell." },
    { title: "Which faults does a run survive?", path: "checks/faults/", desc: "The fault levels, from calm to every family at once." },
    { title: "What does the core promise?", path: "checks/claims/", desc: "Each oracle of the core, with the planted bug that it must catch." },
    { title: "Who judges a run?", path: "checks/judges/", desc: "The judges of the journal, the state machine, the election and the cell." },
    { title: "Which walks run each flavor?", path: "checks/walks/", desc: "Each flavor of the core, with its walks and its trace view." },
    { title: "Does the code stay inside a model?", path: "checks/models/", desc: "Quint models that follow the walks step by step." },
    { title: "Would a test see a bug?", path: "checks/mutants/", desc: "Mutants of the core, and hard assertions in release." },
    { title: "What runs on each change?", path: "checks/ci/", desc: "The jobs of each pull request, and the nights." },
    { title: "Where does paros leave the papers?", path: "checks/departures/", desc: "Each rule that the papers do not give, with its check." },
  ],
};

/** The pages of a section after its index. */
export function pagesOf(section: string): Page[] {
  return (SECTIONS[section] ?? []).filter((p) => p.path !== section);
}

/** The page of a section at `path`; a path with no page fails the build. */
export function pageAt(path: string): Page {
  const page = Object.values(SECTIONS).flat().find((p) => p.path === path);
  if (!page) throw new Error(`sections.ts has no page ${path}`);
  return page;
}

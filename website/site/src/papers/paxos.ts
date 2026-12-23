// Part 1 of the course: single-decree Paxos, sections 1 and 2 of "Paxos Made
// Simple" (docs/references/papers/paxos-made-simple/). Section 3 is the part
// `multi-paxos`.
import type { Paper } from "../papers";

const paper: Paper = {
  slug: "paxos",
  order: 1,
  title: "Paxos Made Simple: one value",
  authors: "Leslie Lamport",
  year: 2001,
  link: "https://lamport.azurewebsites.net/pubs/paxos-simple.pdf",
  sections: ["1", "2.1", "2.2", "2.3", "2.4", "2.5"],
  topics: [
    { slug: "the-problem", core: true, part: "The problem", title: "What must a consensus algorithm guarantee?", sections: ["1", "2.1"] },
    { slug: "one-acceptor", core: true, part: "The problem", title: "Why is one acceptor not enough?", sections: ["2.2"] },
    { slug: "accept-the-first", part: "The problem", title: "What if each acceptor accepts only the first proposal?", sections: ["2.2"] },
    { slug: "proposal-numbers", core: true, part: "The problem", title: "How do we tell proposals apart?", sections: ["2.2"] },
    { slug: "one-value-only", part: "The safety rule", title: "How can more than one proposal be chosen, but only one value?", sections: ["2.2"] },
    { slug: "the-induction", part: "The safety rule", title: "How can we prove that every later proposal has the chosen value?", sections: ["2.2"] },
    { slug: "the-invariant", part: "The safety rule", title: "Which value can a proposer issue?", sections: ["2.2"] },
    { slug: "prepare", part: "The algorithm", title: "How can a proposer know what will be accepted later?", sections: ["2.2"] },
    { slug: "acceptor-rule", part: "The algorithm", title: "When can an acceptor accept a proposal?", sections: ["2.2"] },
    { slug: "acceptor-memory", part: "The algorithm", title: "What must an acceptor remember?", sections: ["2.2"] },
    { slug: "two-phases", core: true, part: "The algorithm", title: "What is the complete algorithm?", sections: ["2.2"] },
    { slug: "old-value-wins", core: true, part: "The algorithm", title: "What happens when a second proposer wants another value?", sections: ["2.2"] },
    { slug: "abandon", part: "The algorithm", title: "What if a proposer gives up in the middle?", sections: ["2.2"] },
    { slug: "learning", part: "Learning and progress", title: "How does a learner find out the chosen value?", sections: ["2.3"] },
    { slug: "learn-again", part: "Learning and progress", title: "What if nobody learns the chosen value?", sections: ["2.3"] },
    { slug: "progress", core: true, part: "Learning and progress", title: "Can Paxos run with no end and choose nothing?", sections: ["2.4"] },
    { slug: "implementation", part: "Learning and progress", title: "How do real processes run this algorithm?", sections: ["2.5"] },
  ],
};
export default paper;

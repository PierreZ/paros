// Matchmaker Paxos (docs/references/papers/matchmaker-paxos/). Only the
// sections with a page are in the list for now.
import type { Paper } from "../papers";

const paper: Paper = {
  slug: "matchmaker",
  title: "Matchmaker Paxos",
  order: 3,
  authors: "Michael Whittaker, Neil Giridharan, Adriana Szekeres, Joseph M. Hellerstein, Heidi Howard, Faisal Nawab, Ion Stoica",
  year: 2021,
  link: "https://mwhittaker.github.io/publications/matchmaker_paxos.pdf",
  sections: ["3.1", "3.2"],
  topics: [
    { slug: "overview", title: "A configuration for each round", sections: ["3.1", "3.2"] },
  ],
};
export default paper;

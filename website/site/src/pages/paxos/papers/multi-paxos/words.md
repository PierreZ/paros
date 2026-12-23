---
layout: ../../../../layouts/Paper.astro
paper: multi-paxos
topic: words
scenes: "words"
description: Each paper has its own words for the same roles, numbers and messages.
---

Each paper has its own words for the same things. **The next parts of this course use the words of
the third column.** PMMC is ["Paxos Made Moderately Complex"](https://www.cs.cornell.edu/courses/cs7412/2011sp/paxos.pdf).

| Paxos Made Simple | PMMC | Matchmaker and Compartmentalized papers | paros |
|---|---|---|---|
| proposal number | ballot number | round (Matchmaker) | `Ballot` |
| prepare request | p1a | Phase1a | `Prepare` |
| promise, in the answer to a prepare request | p1b | Phase1b | `Promise` |
| accept request | p2a | Phase2a | `Accept` |
| acceptance, the answer to an accept request | p2b | Phase2b | `Accepted` |
| an acceptor accepts a proposal | an acceptor accepts a pvalue | an acceptor votes for a value | an acceptor accepts a command |
| instance | slot | log entry; also slot (Compartmentalized) | `Slot` |
| chosen | chosen, decided | chosen | chosen |
| a message with the chosen command: no name | decision | no name | `Commit` |
| distinguished proposer, leader | leader | leader | leader |
| learner | replica | replica | replica |
| server, with all the roles | a machine with more than one role | - | node (`ColocatedNode`) |
| no-op | no word | no-op (Matchmaker), noop (Compartmentalized) | `Noop` |

<div data-scene="words"><p class="aside">The animation needs JavaScript.</p></div>

Two words are dangerous:

- A *round* is only the first part of a ballot in PMMC. In the Matchmaker paper, it is the whole
  number.
- *Accepted* is not *chosen*. One acceptor accepts, and a majority chooses.

The first slot is different too. It is 1 in Lamport's example and in PMMC, and 0 in the
two later papers and in paros.

## In paros

- The messages are in [`message.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/contract/message.rs), and `Ballot` and `Slot` are in
  [`types.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/types.rs).
- A replica that knows no chosen slot waits for slot 0: [`first_unchosen`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/replica.rs).

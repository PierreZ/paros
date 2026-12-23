---
layout: ../../../../layouts/Paper.astro
paper: multi-paxos
topic: clients-and-duplicates
scenes: "clients-and-duplicates"
description: A command has an id, so a replica can see a copy and execute the command only one time.
---

A client sends a command and gets no answer. It cannot know if the command was lost, or only the
answer.

In ["Paxos Made Moderately Complex"](https://www.cs.cornell.edu/courses/cs7412/2011sp/paxos.pdf) (PMMC), the client sends the command again until an answer comes. But then one command
can be in the log two times, and a deposit must not run two times.

So a command has an id: the name of the client and a new number for each command. A copy keeps its
id.

**A replica executes a command only if no earlier slot has a command with the same id.** A check at
the arrival is not enough: a new leader possibly does not know the original yet. So the check is at
the execution.

<div data-scene="clients-and-duplicates"><p class="aside">The animation needs JavaScript.</p></div>

A copy needs an answer too, but PMMC sends none. A server that keeps the last output of each client
can send it again.

## Find the leader

["Paxos Made Live"](https://research.google/pubs/paxos-made-live-an-engineering-perspective/) describes the lock service Chubby. There, a server that is not the
leader (the *master*) answers with the address of the master.

If the master lost its place during a request, an *epoch number* shows it, and Chubby stops the
request.

## In paros

- [`Request`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/journal/command.rs) has the client and the id that the client gave.
- paros keeps the last id and the last outcome of each client, in the
  [client table](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/journal/state.rs). The same id again gets the same outcome.
- A client that gets no result sends [the same request again](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal/src/handle.rs).

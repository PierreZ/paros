# The failure contract

This page says what a compartmentalized journal owes when one of its roles stops answering. For
each role it answers three questions: what makes the journal degraded, what triggers a
reconfiguration, and what heals in the background. Pierre decided the contract on 2026-12-23, and
on 2026-12-24 that one replica answers each slot, as in the paper (#2090 (a silent replica slows
writes)).
`main` does not keep every row yet: the column "On `main`" says which, and L36 of
`known-limits.md` lists the gaps.

The model is FoundationDB. There, a storage server that is lost triggers no recovery of the
transaction system, and a TLog that does not answer does. The class of a role alone says what
its failure does.

## What the papers say

The two papers give no rule for a silent role. Their answer to a lost machine is a fast
reconfiguration, chosen by a party outside the protocol.

- Compartmentalized Paxos §1, §2.1: no perfect failure detector, crash failures only, and at
  most `f` machines fail. Who judges that a role is silent is ours to define.
- Compartmentalized Paxos §3.1, §4.1, §4.2: at least `f + 1` proxy leaders, batchers and
  unbatchers, and the sender picks one at random. The paper says nothing of one that is down.
- Compartmentalized Paxos §3.1: more machines shorten the time to `f` failures, "mitigated by
  fast reconfiguration".
- Compartmentalized Paxos §3.2: a grid has at least `f + 1` rows and `f + 1` columns. After `f`
  losses, one whole column and one whole row are left, and the grid is live only if the work
  reaches them.
- Matchmaker Paxos §4.2: the choice of a configuration is "orthogonal", made by an
  administrator or an external service.
- Matchmaker Paxos §4.3, §4.4: a new configuration is active after one round trip, the new
  acceptors need no warm-up, and Phase 1 bypassing delays no command.
- Matchmaker Paxos §5: replicas are added and removed at any time, and a new replica copies its
  state from another one. The matchmakers change by a handover and are off the critical path.

frankenpaxos has no rule either: its proxy leader draws a random write quorum for each `Phase2a`
and avoids no acceptor (`docs/references/frankenpaxos/04-compartmentalization.md`). paros
replaced the random draws with a fixed rule (D1 of `paper-departures.md`), so it must say how
the fixed rule avoids a dead member. That is why paros has skip rules that the papers do not
write.

## The classes

The generation of paros is the acceptor configuration that the matchmakers hold. Its recovery is
a move to a new configuration.

| Class | Roles | Rule of the class |
|---|---|---|
| A. The write generation | Leader, acceptors | A role that does not answer ends the generation: a new leader, or a new configuration without the silent member. The write path has no lasting degraded mode. A skip is only a bridge until the move. |
| B. Outside the generation | Replicas | A loss loses no write and never triggers a move. One replica answers each slot, so the writes that a silent one should answer wait until the client sends again. The owner replaces the replica in the background, and the new one counts for the slots that it holds. |
| C. The base | Matchmakers | A loss within `f` changes nothing in the write path. The owner hands the set over in the background. |
| D. The edge | Proxy leaders, batchers, unbatchers, journal controllers | No state. The caller goes around a silent one, but for an unbatcher: nobody skips it, and the writes whose answers it had wait until the client sends again. A replacement is a booking, never a move. A new machine at the address of a lost one runs its proxy leaders, batchers and unbatchers before the booking: for the journal it is a restart at the same address. |

Three rules hold for every class:

- **Going around is local, and it is safe when it is wrong.** The party that sees a silence (a
  leader, a client, a reader) goes around it at once, on its own evidence. It never changes a
  configuration.
- **One owner replaces.** Only the journal controller turns a silence into a replacement, for
  every role of the journal. It decides on what the roles report.
- **Only a failure triggers.** No latency value and no load value triggers an action. A slow
  member is silent for the owner's window, and it is replaced, or it is not, and it stays.

The owner's window has one value for each class: short for the acceptors, longer for the roles
that heal in the background.

## The contract, role by role

Each row says what the journal owes when one copy of the role stops answering. "Degraded" means
that the journal still does all its work with less margin, and `status` says so.

| Role | Class | At once | Triggers a reconfiguration | Heals in the background | On `main` |
|---|---|---|---|---|---|
| Leader | A | Writes stop until the next leader. | No: a new ballot on the same configuration. | Nothing. | Yes |
| Acceptor | A | The leader goes around it: another quorum on a majority, another column on a grid. Degraded. | Yes, on a majority as on a grid: after the short window, a move to a configuration with a spare in its place. | The old configuration is collected, then the old node retires. | Majority: yes. Grid: a reader skips a row (D5, judged by the walk `silent-grid-reads`), and a leader skips a column (D19, judged by the walk `lost-member`) |
| Acceptor grid with several silent members | A | Each part of the work needs one whole line of the grid. Writes use any whole column. An election, a move and a linearizable read use any whole row; an election and a move also need one answer in each other row of an older configuration (the seal, D5 and M6 of `paper-departures.md`). No whole column: writes stop. No whole row: the leader in place goes on writing, with no election and no linearizable read. | Yes, from the first silent member, one move for all of them. The move needs one whole row of the old grid and one answer in each other row. With these it heals a grid with no whole column. With less, the journal holds. | As for one acceptor. | The move, the hold, the skip of a row by a reader and the skip of a column by a leader: yes |
| Replica | B | Some writes wait: a slot has one replica that answers it, and when that one is silent, the client sends again and every replica answers the copy. No write is lost. Degraded. | Never. | The owner books a new replica, it copies the log from a peer, and then it counts for the floor. | The wait and the answer to the copy: yes. A journal of parosd has three replicas. No handle reads from a replica. A replica that lost its store starts empty at the same place. A replica of a machine that is gone gets a new place, and copies the log (D15; `cell.md`, "The replica of a silent machine") |
| Matchmaker | C | Nothing, while `f + 1` of `2f + 1` answer. Degraded. | Never for the acceptors. A handover of the matchmaker set by its owner. | The new member takes the bootstrap of the set. | Yes |
| Proxy leader | D | The leader hands it no slot. Degraded. | Never. | The owner books a new one. | The skip: D14. The journal controller names the silent one and each running task takes a new place (D21). The cell books it on another machine (`cell.md`) |
| Batcher | D | The client sends again to another one. | Never. | The owner books a new one. | As for a proxy leader (D20, D21) |
| Unbatcher | D | Some writes wait: a replica (with no tier, the leader's own) takes the unbatchers in turn and skips none, so the client sends again, and the copy is answered through the next one. No write is lost. | Never. | The owner books a new one. | As for a proxy leader (D21) |
| Journal controller | D | Another controller of the journal acts. Two at once are safe. | Never. | The cell books a new one. | Another one acts: yes. The cell books a new one under a new id (`cell.md`) |

What the contract promises for the whole journal:

- **One lost machine never stops a journal and loses no write.** While the machine is down, the
  leader goes around a silent acceptor and a silent proxy leader, and a client around a silent
  batcher. The move ends the degraded state when a spare exists. The cell then gives the journal a
  new spare on another machine (`cell.md`, "The spares of a silent machine").
- **A silent replica or unbatcher makes some writes wait.** Each of these writes waits until the
  client sends it again (`Tunables::resend`, 500 ms). This follows the paper: Compartmentalized
  Paxos §3.3 lets one replica answer each command, and says nothing of one that is down. The wait
  lasts until the machine is back or its role is replaced. A shorter wait is work for a later
  optimization (#2090).
- **With no spare, the journal stays degraded and says so.** It does not hold its writes, it
  moves to no smaller shape, and no shape is refused at creation for this reason.
- **A machine that returns before the move is taken back** as soon as it answers. A machine that
  returns after the move is a spare again, unless a matchmaker holds its node retired (M3 of
  `paper-departures.md`). A lost store comes back under a new id.
- **A machine that returns after the cell gave its seat to another one** loses its acceptor. The
  journal replaces it although it works, only while every member answers, and the cell
  withdraws it once no leader can need its votes (`cell.md`, "An acceptor that works leaves").
- **A second loss in the same class before the heal** is inside the contract only when the
  shape tolerates it. Else the journal holds, and `journal status` names the reason, a
  member that it waits for when the reason has one, and since how long.

## What a move costs, and what it waits for

A move copies no vote to the new acceptors (Matchmaker Paxos §4.3). The slots already chosen
stay on the learners. The leader carries its open slots to the new ballot, with no Phase 1 on the
new configuration (Phase 1 bypassing, §4.4). New slots go straight to Phase 2 on the new
configuration. So the cost of a move follows the slots in flight, not the log.

paros adds a fence to the paper (M6 of `paper-departures.md`). The leader sends a `Prepare` of
the new ballot to each old configuration, and it holds every decision of the new ballot until a
Phase 1 quorum of each one promised. So a move needs the old configuration to answer: on a grid,
one whole row and one answer in each other row. A move whose fence stays open for an election
timeout ends the leadership.

The old configuration stays needed until GC, because a later election must get a Phase 1 quorum
of it. The GC waits for the durable reports of the learners (D7 and M9 of
`paper-departures.md`), and the controller holds the next move until GC is effective (rule 9 of
the table in `crates/lib/paros-controller/src/rules.rs`). So the classes are linked: a learner
that is down stops no write, but when fewer than `f + 1` learners report, GC waits, and with it
the retirement of the old node and the next move. With a replica tier (D15 of
`paper-departures.md`), its replicas are the learners, else the nodes of the configuration. A
tier of `f + 1` replicas waits for each of them; a tier of `2f + 1`, as parosd books, does not.

## How each write completes

Each durable write of the protocol goes to a group. It completes at a quorum of the group, or
only at all of it. No general rule says "quorum everywhere": this table says it for each write.

| Write | Group | Completes at | Kind | From |
|---|---|---|---|---|
| Vote of a slot (Phase 2), majority configuration | The acceptors of the configuration | A majority | Quorum | Both papers |
| Vote of a slot (Phase 2), grid configuration | The acceptors of one column | Every acceptor of the column | Write-all in the column | Compartmentalized Paxos §3.2 |
| Promise of a campaign (Phase 1), for each configuration of its history | Majority: the acceptors. Grid: one row | Majority: a majority. Grid: every acceptor of the row, and for an older configuration one acceptor of each other row | Quorum, or write-all in the row | Both papers |
| Registration of a configuration | The matchmakers of the set | `f + 1` of `2f + 1` | Quorum | Matchmaker Paxos §3.2 |
| GC floor | The matchmakers of the set | `f + 1`. The leader sends on to the others and waits for none. | Quorum | Matchmaker Paxos §3.4 |
| Retirement check of a removed node | The matchmakers of the set | Every matchmaker | Write-all | M1 of `paper-departures.md` |
| Matchmaker handover: the stop, then the choice of the new set | The old set | `f + 1`, then a majority | Quorum | Matchmaker Paxos §5 |
| Matchmaker handover: the first write of the new set | The new set | A majority. The owner sends on to the others. | Quorum | M7 of `paper-departures.md` |
| Chosen value to the learners | Every node and replica | Nothing waits. The acceptor floor moves at the `f + 1`-th highest durable report. | Quorum | D7 of `paper-departures.md` |

Three groups are write-all, and the contract covers each:

- **A column of a grid.** The leader skips a column with a silent acceptor, and the move makes
  the column whole again.
- **A row of a grid.** A campaign or a read takes another row, and the move makes the row whole
  again.
- **The matchmaker set, for a retirement check only.** The check waits for the handover that
  replaces the silent matchmaker. It is background work: no write of a client waits for it.

## How a change keeps the contract

A change to the behaviour of a role on a failure must keep its row. Each row gets one simulation
judge, with a control without the rule that turns the judge red. A row whose judge does not
exist yet is a gap of L36.

One point is open: the values of the windows. A role with no data moves as soon as the failure
detector of the network finds its machine dead (`Network::is_dead`: 4 s after a crash, up to
14 s after a cut), and a replica, a node and a matchmaker once the machine is dead for 60 s
(`Tunables::replica_silence`): the last two get a new spare then, long after the journal moved its
votes. FoundationDB
also waits 60 s before it copies the data of a silent machine
(`DATA_DISTRIBUTION_FAILURE_REACTION_TIME`). In parosd-sim, 24 seeds with about 200 s of faults
each moved 10 replicas with a window of 20 s, 7 with 30 s and none with 60 s: with 60 s, a restart
or a cut starts no copy of a log. For the acceptors, a walk where feedback arrives late must make
the window matter first (L15 of `known-limits.md`).

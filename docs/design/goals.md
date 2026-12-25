# The goals of paros

The long-term goals of paros. They say what paros is for and how it is built. Goals 1 to 6
describe the service (`parosd`). Its MVP, one cell that heals itself, is being built beside the
consensus core and the journal (root `AGENTS.md`). After it, the one cell is prepared for many
(`docs/design/universe.md`). The frontend, a second cell and the move of a namespace are
parked. Goals 2 and 11 also guide the journal controller. The website reads this table for its
`/parosd/` page.

## The goals

| # | Goal | In short |
|---|---|---|
| 1 | **A journal service for tenants** | Four calls: `Write`, `Read`, `Truncate`, `SetLeader`. A durable, ordered, fenced log. paros owns the log, never the state. |
| 2 | **The cell heals with nobody watching** | After the faults stop, each journal and each set is whole again within one bound, or reports a true reason. |
| 3 | **paros eats its own food** | State is in journals, who acts is an election on a journal, agreement is a Paxos flavor of the core. The control plane gets no call that a tenant does not have. |
| 4 | **One shape at every level** | Universe, cell and namespace are each a control journal, a pure fold and one coordinator. Levels talk only through records. |
| 5 | **The person says what, the system says where** | A person types names and what a journal must survive. The system chooses machines and ids, and refuses what it cannot place. |
| 6 | **Everything can move** | A namespace moves to another cell with no change of protocol, and a cell is rolled out by evacuation. |
| 7 | **Layers that stand alone** | Each layer is a crate that a program that is not paros can use alone. A layer depends only on the layers below it. The core has no tenant. |
| 8 | **Every role is a pure actor** | A deterministic step, persist before send, a refusal is data. I/O is only in adapters. So each layer has its model, its walk and its trace check. |
| 9 | **Proved before built** | No protocol rule merges before a check that passes with it and a control that fails without it, and no excuse in simulation. The check is a simulation judge while Specular runs are postponed (`docs/specular.md`). |
| 10 | **Everything simulates, and it runs in the browser** | Every layer, and the whole service, runs in the deterministic simulation. The same code compiles to wasm and runs in a browser. |
| 11 | **Easy to operate** | The service operates itself: it heals and it scales with no person in the loop. What a person would do by hand, a component does. Each component has one duty, and offers it as a call. |

When you add a crate, ask: can a program that is not paros use it alone (goal 7)?

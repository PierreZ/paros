# The issues of `parosctl status --json`

Each level of `status` has `issues`, the list of what is wrong. Each issue is one object:

```json
{"message":"Node 10.0.0.4:4500 is DOWN. Start it again.","name":"node_down","node":"10.0.0.4:4500"}
```

- `name` says what is wrong. A script matches this. A name keeps its meaning: when the
  meaning must change, the name goes away and a new one comes.
- `message` is the line that a person reads. It can change at any time.
- `node` or `journals` says what the issue is about, and the table says which of the two a
  name has. `journals` lists every journal, also when the message names only the first ones.

Read `available` or `state` before `issues`: an empty list does not say that all is well.
When no node answers, `state` is `no_answer`, or `unknown` after a short `--timeout`, and the
only issue can be `node_in_other_cell`. `universe status` has the `state` of its cell in
`cells`. `node status` has `state` and no `available`: for a node that is down it says
`"state":"down"`, and has no issue for it.

One name can be there more than one time, for example `node_down` for two nodes. The order of
the issues means nothing. A new version can add a name or a key, so a script passes over the
ones that it does not know.

"Where" is the level of `status` that has the name. "Every level" is every level but
`universe`, and `universe` too when no node answers.

| Name | About | Where | What it means |
| --- | --- | --- | --- |
| `node_down` | `node` | `cell`, `journal` | The node does not answer. Start it again, unless another cell has its address: then `message` of `cell` says it, and `journal` also has `node_in_other_cell`. |
| `node_new` | `node` | `cell` | A new node answers at the address of a node that lost its disk. The cell did not take it yet. |
| `node_lost_disk` | `node` | `cell`, `journal` | The node lost its disk. For `journal`: the tasks of the journal on it are gone. |
| `node_unknown` | `node` | `cell`, `journal` | Nobody could say if the node is up. It gave no answer yet, and can be only slow. Or it does not answer here, and the controller does not say that it is down. |
| `node_no_answer` | `node` | `cell` | The node did not answer, and nobody could list the nodes of the cell. |
| `node_not_heard` | `node` | `cell`, `node` | The node is up, and the controller of the cell does not hear it. The network between the two can be cut, or the controller is slow. |
| `node_in_other_cell` | `node` | every level | The address is in another cell. When it is the address of a node of this cell that is down, `cell` has only `node_down`. |
| `tasks_lost_store` | `node` | `journal` | The node is up, and tasks of the journal on it lost their store. |
| `controller_down` | `node` | `cell` | The controller of the cell does not answer. Another node takes its place. |
| `journal_short` | `journals` | `cell`, `tenant`, `namespace` | Each journal works, and a role of it is short of a task. |
| `journal_healing` | `journals` | `cell`, `tenant`, `namespace`, `journal` | Each journal works, and is not whole: it moves to other nodes, a member is down or lost its store, too few replicas are up to move it, or the state of a node is unknown. `journal` has this name only when no other issue says why. |
| `journal_stuck` | `journals` | `cell`, `tenant`, `namespace` | Each journal works, and has no spare for a member that is down or lost its store. |
| `journal_unavailable` | `journals` | `cell`, `tenant`, `namespace` | None of these journals works: too many tasks of one role are down or lost their store. |
| `journal_no_answer` | `journals` | `cell`, `tenant`, `namespace` | No leader of these journals answered. |
| `journal_unknown` | `journals` | `cell`, `tenant`, `namespace` | Nobody could say the state of these journals. |
| `writes_slow` | `journals` | `cell` | Some writes to these journals are slow, because a replica or an unbatcher is down. |
| `no_spare_left` | `journals` | `cell` | These journals cannot replace one more node that loses its disk. |
| `repair_waits` | `journals` | `journal` | A controller of the journal waits. `controllers` says for what. |
| `roles_unknown` | `journals` | `node`, `journal` | Nobody could say which nodes have the roles of these journals. For `node`: which roles this node has in them. |
| `no_controller` | | `cell` | The cell has no controller now. A create waits. |
| `controller_unknown` | | `cell` | Nobody could say which node is the controller of the cell. |
| `create_waits` | | `cell` | Too few nodes are up for a new journal, or the controller hears too few. |
| `nodes_not_listed` | | `cell` | Nobody could list the nodes of the cell. |
| `journals_not_listed` | | `cell`, `node` | Nobody could list all the journals of the cell. |
| `cell_has_issues` | | `universe` | The cell has issues, and `cell status` says which. |

To print the nodes that are down:

```
parosctl cell status --json | jq -r '.issues[] | select(.name == "node_down") | .node'
```
